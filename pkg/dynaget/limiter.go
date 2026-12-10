package dynaget

import (
	"context"
	"sync"
	"time"
)

// DynamicLimiter 为并发下载连接共用的动态全局令牌桶限速器。
// bps <= 0 时不限制速率；运行中可随时通过 SetLimit 调整上限。
type DynamicLimiter struct {
	mu         sync.Mutex
	bps        int64
	tokens     float64
	lastUpdate time.Time
}

// NewDynamicLimiter 创建动态限速器实例。
func NewDynamicLimiter(bps int64) *DynamicLimiter {
	return &DynamicLimiter{
		bps:        bps,
		lastUpdate: time.Now(),
	}
}

// SetLimit 运行中更新最大速率限制（字节/秒），<= 0 表示不限速。
func (l *DynamicLimiter) SetLimit(bps int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bps = bps
	if bps <= 0 {
		l.tokens = 0
	} else if l.tokens > float64(bps) {
		l.tokens = float64(bps)
	}
	l.lastUpdate = time.Now()
}

// Limit 返回当前设定的限速值。
func (l *DynamicLimiter) Limit() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bps
}

// WaitN 在消耗 n 字节前等待令牌就绪。ctx 取消时立即返回错误。
func (l *DynamicLimiter) WaitN(ctx context.Context, n int) error {
	if n <= 0 {
		return nil
	}
	for {
		l.mu.Lock()
		bps := l.bps
		if bps <= 0 {
			l.mu.Unlock()
			return nil
		}
		now := time.Now()
		elapsed := now.Sub(l.lastUpdate).Seconds()
		if elapsed > 0 {
			l.tokens += elapsed * float64(bps)
			maxBurst := float64(bps)
			if maxBurst < 64*1024 {
				maxBurst = 64 * 1024
			}
			if l.tokens > maxBurst {
				l.tokens = maxBurst
			}
			l.lastUpdate = now
		}

		need := float64(n)
		if l.tokens >= need {
			l.tokens -= need
			l.mu.Unlock()
			return nil
		}
		waitSec := (need - l.tokens) / float64(bps)
		l.mu.Unlock()

		waitDur := time.Duration(waitSec * float64(time.Second))
		if waitDur < time.Millisecond {
			waitDur = time.Millisecond
		}
		if waitDur > 200*time.Millisecond {
			waitDur = 200 * time.Millisecond
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

type byteSample struct {
	at    time.Time
	bytes int64
}

// SpeedTracker 统计滑动时间窗口内的实时吞吐速率（字节/秒）。
type SpeedTracker struct {
	mu      sync.Mutex
	window  time.Duration
	samples []byteSample
}

// NewSpeedTracker 创建滑动窗口速率统计器。
func NewSpeedTracker(window time.Duration) *SpeedTracker {
	if window <= 0 {
		window = 5 * time.Second
	}
	return &SpeedTracker{window: window}
}

// Add 记录一次字节吞吐。
func (s *SpeedTracker) Add(n int64) {
	if n <= 0 {
		return
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	s.samples = append(s.samples, byteSample{at: now, bytes: n})
}

// SpeedBps 返回当前窗口的平均速率（字节/秒）。
func (s *SpeedTracker) SpeedBps() int64 {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	if len(s.samples) == 0 {
		return 0
	}
	var sum int64
	earliest := s.samples[0].at
	for _, sample := range s.samples {
		sum += sample.bytes
	}
	dur := now.Sub(earliest).Seconds()
	if dur < 1.0 {
		dur = 1.0
	}
	return int64(float64(sum) / dur)
}

func (s *SpeedTracker) pruneLocked(now time.Time) {
	cutoff := now.Add(-s.window)
	idx := 0
	for idx < len(s.samples) && s.samples[idx].at.Before(cutoff) {
		idx++
	}
	if idx > 0 {
		s.samples = append([]byteSample(nil), s.samples[idx:]...)
	}
}

// FailureWindow 跟踪滑动窗口内分段错误次数，用于在连续故障时降低并发数。
type FailureWindow struct {
	mu          sync.Mutex
	window      time.Duration
	cooldown    time.Duration
	threshold   int
	times       []time.Time
	lastDecay   time.Time
	lastFailure time.Time
}

// NewFailureWindow 创建连续错误统计窗口（默认带 4 秒防雪崩冷却期）。
func NewFailureWindow(window time.Duration, threshold int) *FailureWindow {
	return NewFailureWindowWithCooldown(window, 4*time.Second, threshold)
}

// NewFailureWindowWithCooldown 创建带指定冷却期的连续错误统计窗口。
func NewFailureWindowWithCooldown(window, cooldown time.Duration, threshold int) *FailureWindow {
	return &FailureWindow{
		window:    window,
		cooldown:  cooldown,
		threshold: threshold,
	}
}

// Record 记录一次故障，若窗口内次数达到阈值且已过冷却期，则清空计数并返回 true 触发并发减半。
func (f *FailureWindow) Record() bool {
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastFailure = now

	// 同一波并发超时的尾随错误落在冷却期内时不叠加扣减，防止 8 -> 4 -> 2 -> 1 瞬间雪崩。
	if !f.lastDecay.IsZero() && f.cooldown > 0 && now.Sub(f.lastDecay) < f.cooldown {
		f.times = nil
		return false
	}

	cutoff := now.Add(-f.window)
	kept := f.times[:0]
	for _, t := range f.times {
		if !t.Before(cutoff) {
			kept = append(kept, t)
		}
	}
	kept = append(kept, now)
	f.times = kept
	if len(f.times) >= f.threshold {
		f.times = nil
		f.lastDecay = now
		return true
	}
	return false
}

// LastFailureAt 返回最近一次记录到故障的时间戳。
func (f *FailureWindow) LastFailureAt() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastFailure
}
