package dynaget

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	readBufferSize  = 32 << 10
	maxSegmentRetry = 5
)

var errWorkerYield = errors.New("worker yielded due to concurrency reduction")

type runtimeSegment struct {
	Segment
	inflightEnd int64
	speedBps    int64
	stolen      bool
	lastAt      time.Time
	lastBytes   int64
	cancel      context.CancelFunc
	yielded     bool
}

type probeResult struct {
	URL           string
	StatusCode    int
	TotalSize     int64
	ETag          string
	AcceptRanges  bool
	SupportsRange bool
	ServerHeader  string
	StreamOffset  int64
	StreamEnd     int64
	Resp          *http.Response
}

// Task 代表一个可运行、可动态调节并发和限速的下载任务实例。
type Task struct {
	opts        Options
	router      *NetworkRouter
	limiter     *DynamicLimiter
	speed       *SpeedTracker
	failWindow  *FailureWindow
	partFile    *PartFile

	mu              sync.Mutex
	sources         []string
	activeSourceIdx int
	urlGen          uint64
	refreshMu       sync.Mutex

	totalSize     int64
	etag          string
	acceptsRanges bool
	resumedBytes  int64
	segments      []*runtimeSegment
	nextSegID     int

	activeLimit        int
	ceilingLimit       int
	lastDecayAt        time.Time
	recoverInterval    time.Duration
	recoverQuietPeriod time.Duration
	activeWorkers      int
	serverHeader  string
	cfProbeDone   bool

	epochMu     sync.Mutex
	epochCancel context.CancelFunc
	epochGen    uint64

	lastMetaFlush time.Time
	bytesSinceFl  int64
	fatalErr      error
	doneCh        chan struct{}
	notifyCh      chan struct{}
}

// Download 是启动下载并等待结束的便捷入口函数。
func Download(ctx context.Context, opts Options) (*Result, error) {
	task, err := NewTask(opts)
	if err != nil {
		return nil, err
	}
	return task.Run(ctx)
}

// NewTask 创建可受控的下载任务对象（允许外部在运行中调用 SetMaxConnections / SetRateLimit）。
func NewTask(opts Options) (*Task, error) {
	if err := opts.Normalize(); err != nil {
		return nil, err
	}
	router, err := NewNetworkRouter(&opts)
	if err != nil {
		return nil, err
	}
	sources := append([]string{opts.URL}, opts.MirrorURLs...)
	t := &Task{
		opts:        opts,
		router:      router,
		limiter:     NewDynamicLimiter(opts.RateLimitBps),
		speed:       NewSpeedTracker(5 * time.Second),
		failWindow:   NewFailureWindow(10*time.Second, 4),
		sources:      sources,
		activeLimit:        opts.MaxConnections,
		ceilingLimit:       opts.MaxConnections,
		recoverInterval:    12 * time.Second,
		recoverQuietPeriod: 10 * time.Second,
		doneCh:             make(chan struct{}),
		notifyCh:    make(chan struct{}, 16),
	}
	return t, nil
}

// SetMaxConnections 运行中动态调整最大并发连接上限。
func (t *Task) SetMaxConnections(n int) {
	if n < MinConnections {
		n = MinConnections
	}
	if n > MaxAllowedConnections {
		n = MaxAllowedConnections
	}
	t.mu.Lock()
	old := t.activeLimit
	t.ceilingLimit = n
	t.activeLimit = n
	if n < old {
		t.shrinkExcessWorkersLocked(nil)
	}
	t.mu.Unlock()
	t.wake()
}

// SetRateLimit 运行中动态调整全局限速（字节/秒，<= 0 表示不限速）。
func (t *Task) SetRateLimit(bps int64) {
	t.limiter.SetLimit(bps)
}

// Run 执行完整下载流程直至完成、取消或发生不可恢复错误。
func (t *Task) Run(ctx context.Context) (*Result, error) {
	startedAt := time.Now()
	defer close(t.doneCh)

	if t.opts.Force {
		_ = CleanPartAndMeta(t.opts.OutputPath)
	}

	// 预先为域名多 A 记录探测排序最优节点
	t.router.WarmupHost(ctx, t.currentSourceURL())

	// 若之前已有断点，优先走首段断点校验并复用响应流；否则全新探测
	var firstProbe *probeResult
	var err error
	if loaded, ok := LoadValidMeta(t.opts.OutputPath); ok && t.matchesResumeIdentity(loaded) {
		firstProbe, err = t.resumeOrReset(ctx, loaded)
	} else {
		_ = CleanPartAndMeta(t.opts.OutputPath)
		firstProbe, err = t.probeFresh(ctx)
	}
	if err != nil {
		t.emit(Event{Event: "failed", URL: t.currentSourceURL(), Error: err.Error()})
		return nil, err
	}

	t.mu.Lock()
	t.serverHeader = firstProbe.ServerHeader
	t.totalSize = firstProbe.TotalSize
	t.etag = firstProbe.ETag
	t.acceptsRanges = firstProbe.SupportsRange
	t.mu.Unlock()

	t.emit(Event{
		Event:        "probe",
		URL:          firstProbe.URL,
		Status:       firstProbe.StatusCode,
		TotalBytes:   firstProbe.TotalSize,
		ETag:         strings.Trim(firstProbe.ETag, `"`),
		AcceptRanges: firstProbe.SupportsRange,
		Server:       firstProbe.ServerHeader,
		Proxy:        t.router.ProxyDisplay(firstProbe.URL),
	})

	if ip, cached := t.router.CurrentIP(hostFromURL(firstProbe.URL)); ip != "" && cached {
		t.emit(Event{
			Event:      "prefer_ip",
			Host:       hostFromURL(firstProbe.URL),
			SelectedIP: ip,
			Cached:     true,
			Reason:     "cache_hit",
		})
	}

	pf, err := OpenPartFile(t.opts.OutputPath)
	if err != nil {
		if firstProbe.Resp != nil {
			_ = firstProbe.Resp.Body.Close()
		}
		return nil, err
	}
	t.partFile = pf

	if !firstProbe.SupportsRange {
		err = t.runSingleStream(ctx, firstProbe.Resp)
		return t.finishRun(ctx, startedAt, err)
	}

	// 分段模式：如果是全新开始则初始化分段表；若为断点恢复则把 firstProbe.Resp 接入对应的第一个未完成段
	var initialSeg *runtimeSegment
	var initialResp *http.Response
	t.mu.Lock()
	if len(t.segments) == 0 {
		t.initSegmentsLocked(firstProbe.TotalSize)
	}
	if firstProbe.Resp != nil {
		for _, seg := range t.segments {
			if seg.State != SegmentDone && seg.Current == firstProbe.StreamOffset {
				seg.State = SegmentActive
				initialSeg = seg
				initialResp = firstProbe.Resp
				break
			}
		}
		if initialSeg == nil {
			_ = firstProbe.Resp.Body.Close()
		}
	}
	t.mu.Unlock()

	t.saveMetaSnapshot()
	err = t.runSegmentedPool(ctx, initialSeg, initialResp)
	return t.finishRun(ctx, startedAt, err)
}

func (t *Task) finishRun(ctx context.Context, startedAt time.Time, runErr error) (*Result, error) {
	if t.partFile != nil {
		_ = t.partFile.Sync()
		_ = t.partFile.Close()
	}

	if runErr != nil {
		// 无论是主动取消（ctx.Err）还是出错中断，若有合法分段进度则保留 .part 和 .part.meta 供续传
		if t.acceptsRanges && t.totalSize > 0 {
			t.saveMetaSnapshot()
		}
		downloaded, total, _ := t.progressSnapshot()
		if ctx.Err() != nil {
			t.emit(Event{
				Event:           "paused",
				DownloadedBytes: downloaded,
				TotalBytes:      total,
				Percent:         calcPercent(downloaded, total),
			})
			return nil, ctx.Err()
		}
		t.emit(Event{Event: "failed", Error: runErr.Error()})
		return nil, runErr
	}

	// 校验可选 SHA-256 并原子重命名成品
	actualSHA, err := FinalizeFile(t.opts.OutputPath, t.opts.ExpectedSHA256)
	if err != nil {
		t.emit(Event{Event: "failed", Error: err.Error(), SHA256: actualSHA})
		return nil, err
	}

	total := t.totalSize
	if total <= 0 {
		if info, statErr := os.Stat(t.opts.OutputPath); statErr == nil {
			total = info.Size()
		}
	}
	dur := time.Since(startedAt)
	ip, _ := t.router.CurrentIP(hostFromURL(t.currentSourceURL()))

	t.emit(Event{
		Event:           "completed",
		Path:            t.opts.OutputPath,
		TotalBytes:      total,
		DownloadedBytes: total,
		Percent:         100,
		SHA256:          actualSHA,
		DurationMs:      dur.Milliseconds(),
		SelectedIP:      ip,
	})

	return &Result{
		OutputPath:      t.opts.OutputPath,
		TotalBytes:      total,
		DownloadedBytes: total,
		ResumedBytes:    t.resumedBytes,
		ETag:            t.etag,
		SHA256:          actualSHA,
		SelectedIP:      ip,
		ActiveSourceURL: t.currentSourceURL(),
		Duration:        dur,
	}, nil
}

func (t *Task) probeFresh(ctx context.Context) (*probeResult, error) {
	return t.doProbeRequest(ctx, t.currentSourceURL(), 0, -1)
}

func (t *Task) resumeOrReset(ctx context.Context, meta *MetaFile) (*probeResult, error) {
	var firstUnfinished *Segment
	var resumed int64
	for i := range meta.Segments {
		seg := &meta.Segments[i]
		resumed += seg.Current - seg.Start
		if firstUnfinished == nil && seg.State != SegmentDone && seg.Current < seg.End {
			firstUnfinished = seg
		}
	}

	// 断点里所有段都已完成时直接验证远端 ETag，不重新拉取正文
	if firstUnfinished == nil {
		probe, err := t.doHeadOrTinyProbe(ctx, t.currentSourceURL())
		if err == nil && probe.ETag == meta.ETag && probe.TotalSize == meta.TotalSize {
			t.loadSegmentsFromMeta(meta, resumed)
			return probe, nil
		}
		_ = CleanPartAndMeta(t.opts.OutputPath)
		return t.probeFresh(ctx)
	}

	probe, err := t.doProbeRequest(ctx, t.currentSourceURL(), firstUnfinished.Current, firstUnfinished.End-1)
	if err != nil {
		return nil, err
	}
	// 严格校验 ETag 与总长：任一变化或不支持 Range 时清理旧半包从零下载
	if !probe.SupportsRange || probe.TotalSize != meta.TotalSize || probe.ETag != meta.ETag || probe.StreamOffset != firstUnfinished.Current {
		if probe.StatusCode == http.StatusOK && !probe.SupportsRange {
			// 新版本且服务端不支持 Range，直接清理旧记录并使用刚打开的 200 流从 0 下载
			_ = CleanPartAndMeta(t.opts.OutputPath)
			return probe, nil
		}
		if probe.Resp != nil {
			_ = probe.Resp.Body.Close()
		}
		_ = CleanPartAndMeta(t.opts.OutputPath)
		return t.probeFresh(ctx)
	}

	t.loadSegmentsFromMeta(meta, resumed)
	return probe, nil
}

func (t *Task) loadSegmentsFromMeta(meta *MetaFile, resumed int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.segments = make([]*runtimeSegment, 0, len(meta.Segments))
	maxID := 0
	for _, s := range meta.Segments {
		st := s
		if st.Current >= st.End {
			st.State = SegmentDone
		} else {
			st.State = SegmentPending
		}
		if st.ID > maxID {
			maxID = st.ID
		}
		t.segments = append(t.segments, &runtimeSegment{
			Segment:     st,
			inflightEnd: st.Current,
		})
	}
	t.nextSegID = maxID + 1
	t.resumedBytes = resumed
}

func (t *Task) doHeadOrTinyProbe(ctx context.Context, rawURL string) (*probeResult, error) {
	p, err := t.doProbeRequest(ctx, rawURL, 0, 0)
	if p != nil && p.Resp != nil {
		_ = p.Resp.Body.Close()
		p.Resp = nil
	}
	return p, err
}

func (t *Task) doProbeRequest(ctx context.Context, rawURL string, start, end int64) (*probeResult, error) {
	for attempt := 0; attempt < 2; attempt++ {
		gen := t.currentURLGen()
		curURL := t.currentSourceURL()
		if attempt == 0 && rawURL != "" {
			curURL = rawURL
		}
		req, err := t.newRequest(ctx, http.MethodGet, curURL)
		if err != nil {
			return nil, err
		}
		if end >= start {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		} else {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
		}

		resp, err := t.router.Client().Do(req)
		if err != nil {
			// 若开启多源且主源探测即失败，尝试换备用源
			if attempt == 0 && t.switchToNextMirror() {
				continue
			}
			return nil, err
		}
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			_ = resp.Body.Close()
			if attempt == 0 && t.refreshSourceURL(ctx, gen, curURL) == nil {
				continue
			}
			return nil, ErrURLRefreshUnavailable
		}
		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && start > 0 {
			_ = resp.Body.Close()
			return &probeResult{URL: curURL, StatusCode: resp.StatusCode, SupportsRange: false}, nil
		}
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			if attempt == 0 && t.switchToNextMirror() {
				continue
			}
			return nil, fmt.Errorf("%w：服务端返回 HTTP %d", ErrDownloadFailed, resp.StatusCode)
		}

		etag := strings.TrimSpace(resp.Header.Get("ETag"))
		serverHdr := resp.Header.Get("Server")
		if resp.StatusCode == http.StatusPartialContent {
			sOff, eOff, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
			if ok && total > 0 {
				return &probeResult{
					URL:           curURL,
					StatusCode:    resp.StatusCode,
					TotalSize:     total,
					ETag:          etag,
					AcceptRanges:  true,
					SupportsRange: true,
					ServerHeader:  serverHdr,
					StreamOffset:  sOff,
					StreamEnd:     eOff + 1,
					Resp:          resp,
				}, nil
			}
		}

		// 处理 200 OK 响应
		total := resp.ContentLength
		acceptRanges := strings.EqualFold(strings.TrimSpace(resp.Header.Get("Accept-Ranges")), "bytes")
		// 发了 Range: bytes=0- 且服务端明确回应 200 OK（未返回 206），说明忽略 Range；按规则应回退单流
		supportsRange := false
		if start == 0 && end < 0 && resp.StatusCode == http.StatusOK && acceptRanges && total > 0 && resp.Request != nil && resp.Request.Header.Get("Range") == "" {
			supportsRange = true
		}
		return &probeResult{
			URL:           curURL,
			StatusCode:    resp.StatusCode,
			TotalSize:     total,
			ETag:          etag,
			AcceptRanges:  acceptRanges,
			SupportsRange: supportsRange,
			ServerHeader:  serverHdr,
			StreamOffset:  0,
			StreamEnd:     total,
			Resp:          resp,
		}, nil
	}
	return nil, ErrDownloadFailed
}

func (t *Task) runSingleStream(ctx context.Context, resp *http.Response) error {
	if resp == nil {
		return errors.New("单流响应为空")
	}
	defer resp.Body.Close()

	buf := make([]byte, readBufferSize)
	var offset int64
	lastTick := time.Now()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, err := t.readWithIdle(ctx, resp.Body, buf)
		if n > 0 {
			if waitErr := t.limiter.WaitN(ctx, n); waitErr != nil {
				return waitErr
			}
			if werr := t.partFile.WriteAt(buf[:n], offset); werr != nil {
				return werr
			}
			offset += int64(n)
			t.speed.Add(int64(n))
			if time.Since(lastTick) >= 250*time.Millisecond {
				t.emitProgress(offset, t.totalSize, 1)
				lastTick = time.Now()
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if t.totalSize > 0 && offset != t.totalSize {
					return fmt.Errorf("%w：单流传输提前结束 (%d / %d)", ErrDownloadFailed, offset, t.totalSize)
				}
				return nil
			}
			return err
		}
	}
}

func (t *Task) initSegmentsLocked(total int64) {
	limit := t.activeLimit
	if limit < 1 {
		limit = 1
	}
	count := limit
	if total <= t.opts.MinSplitBytes || limit == 1 {
		count = 1
	} else {
		maxByMin := int(total / t.opts.MinSplitBytes)
		if maxByMin < 1 {
			maxByMin = 1
		}
		if maxByMin < count {
			count = maxByMin
		}
	}

	slice := total / int64(count)
	t.segments = make([]*runtimeSegment, 0, count)
	t.nextSegID = 1
	for i := 0; i < count; i++ {
		start := int64(i) * slice
		end := start + slice
		if i == count-1 {
			end = total
		}
		t.segments = append(t.segments, &runtimeSegment{
			Segment: Segment{
				ID:      t.nextSegID,
				Start:   start,
				Current: start,
				End:     end,
				State:   SegmentPending,
			},
			inflightEnd: start,
		})
		t.nextSegID++
	}
}

func (t *Task) runSegmentedPool(ctx context.Context, initialSeg *runtimeSegment, initialResp *http.Response) error {
	monitorCtx, monitorCancel := context.WithCancel(ctx)
	defer monitorCancel()

	// 启动进度节流通知、元数据定时刷盘、自动 CF 优选检测与慢速备用源切换监视器
	go t.runMonitorLoop(monitorCtx, time.Now())

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if t.isAllDone() {
			return nil
		}

		t.resetActiveToPending(initialSeg)
		epochCtx, epochCancel, epochGen := t.startEpoch(ctx)
		var wg sync.WaitGroup

		// 投递首连复用协程
		if initialSeg != nil && initialResp != nil {
			seg := initialSeg
			resp := initialResp
			initialSeg = nil
			initialResp = nil
			t.mu.Lock()
			t.activeWorkers++
			t.mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				t.workerLoop(ctx, epochCtx, epochGen, seg, resp)
			}()
		}

		// 启动其余并发现程槽位（预开到 MaxAllowedConnections 或按需动态调度）
		t.spawnNeededWorkers(ctx, epochCtx, epochGen, &wg)

		// 等待当前 epoch 内所有 Worker 结束，或者运行中调高并发时补充新 Worker
		waitDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(waitDone)
		}()

	WaitEpoch:
		for {
			select {
			case <-waitDone:
				break WaitEpoch
			case <-t.notifyCh:
				if epochCtx.Err() == nil && !t.isAllDone() {
					t.spawnNeededWorkers(ctx, epochCtx, epochGen, &wg)
				}
			}
		}

		epochCancel()

		t.mu.Lock()
		fatal := t.fatalErr
		t.mu.Unlock()
		if fatal != nil {
			return fatal
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// 如果全部分段均已完成，退出主循环；否则说明发生了节点切换或备用源重建（epoch 重启），继续下一轮
		if t.isAllDone() {
			return nil
		}
	}
}

func (t *Task) spawnNeededWorkers(ctx, epochCtx context.Context, epochGen uint64, wg *sync.WaitGroup) {
	for {
		if ctx.Err() != nil || epochCtx.Err() != nil {
			return
		}
		t.mu.Lock()
		if t.fatalErr != nil || t.activeWorkers >= t.activeLimit {
			t.mu.Unlock()
			return
		}
		seg, stolenFrom, stolenSeg := t.acquireSegmentLocked()
		if seg == nil {
			t.mu.Unlock()
			return
		}
		t.activeWorkers++
		t.mu.Unlock()

		if stolenSeg != nil {
			t.emit(Event{
				Event:      "segment_steal",
				FromWorker: stolenFrom,
				ToWorker:   seg.ID,
				NewStart:   stolenSeg.Start,
				NewEnd:     stolenSeg.End,
			})
		}

		wg.Add(1)
		go func(assigned *runtimeSegment) {
			defer wg.Done()
			t.workerLoop(ctx, epochCtx, epochGen, assigned, nil)
		}(seg)
	}
}

func (t *Task) workerLoop(ctx, epochCtx context.Context, epochGen uint64, seg *runtimeSegment, preResp *http.Response) {
	defer func() {
		t.mu.Lock()
		t.activeWorkers--
		t.mu.Unlock()
	}()

	var stolenFrom int
	var stolenSeg *Segment
	for {
		if seg != nil {
			segCtx, segCancel := context.WithCancel(epochCtx)
			t.mu.Lock()
			seg.cancel = segCancel
			seg.yielded = false
			t.mu.Unlock()

			err := t.processSegment(ctx, epochCtx, segCtx, seg, preResp)
			segCancel()
			preResp = nil
			t.releaseSegmentPending(seg)
			if err != nil {
				if errors.Is(err, errWorkerYield) {
					return
				}
				if ctx.Err() != nil || epochCtx.Err() != nil {
					return
				}
				t.mu.Lock()
				if t.fatalErr == nil {
					t.fatalErr = err
				}
				t.mu.Unlock()
				t.restartEpoch()
				return
			}
			// 本段完成后检查是否有外部动态缩减并发
			seg = nil
		}

		if ctx.Err() != nil || epochCtx.Err() != nil {
			return
		}

		t.mu.Lock()
		if t.fatalErr != nil || t.activeWorkers > t.activeLimit {
			t.mu.Unlock()
			return
		}
		seg, stolenFrom, stolenSeg = t.acquireSegmentLocked()
		t.mu.Unlock()
		if seg == nil {
			return
		}
		if stolenSeg != nil {
			t.emit(Event{
				Event:      "segment_steal",
				FromWorker: stolenFrom,
				ToWorker:   seg.ID,
				NewStart:   stolenSeg.Start,
				NewEnd:     stolenSeg.End,
			})
		}
	}
}

func (t *Task) processSegment(ctx, epochCtx, segCtx context.Context, seg *runtimeSegment, preResp *http.Response) error {
	buf := make([]byte, readBufferSize)
	retry := 0

	for {
		t.mu.Lock()
		yielded := seg.yielded
		cur := seg.Current
		end := seg.End
		if yielded {
			t.mu.Unlock()
			if preResp != nil {
				_ = preResp.Body.Close()
			}
			return errWorkerYield
		}
		if ctx.Err() != nil || epochCtx.Err() != nil {
			t.mu.Unlock()
			if preResp != nil {
				_ = preResp.Body.Close()
			}
			return nil
		}
		if cur >= end {
			seg.State = SegmentDone
			seg.speedBps = 0
			t.mu.Unlock()
			if preResp != nil {
				_ = preResp.Body.Close()
			}
			return nil
		}
		t.mu.Unlock()

		var resp *http.Response
		var usedURL string
		var gen uint64
		var err error
		if preResp != nil {
			resp = preResp
			preResp = nil
			usedURL = t.currentSourceURL()
			gen = t.currentURLGen()
		} else {
			usedURL = t.currentSourceURL()
			gen = t.currentURLGen()
			resp, err = t.openRangeStream(segCtx, usedURL, cur, end-1)
		}

		if err != nil {
			if ctx.Err() != nil || epochCtx.Err() != nil {
				return nil
			}
			if t.isSegYielded(seg) {
				return errWorkerYield
			}
			retry++
			if handleErr := t.handleSegmentFailure(ctx, hostFromURL(usedURL), retry, seg); handleErr != nil {
				return handleErr
			}
			continue
		}

		// 检查 HTTP 状态码
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			_ = resp.Body.Close()
			if refErr := t.refreshSourceURL(ctx, gen, usedURL); refErr != nil {
				return refErr
			}
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			_ = resp.Body.Close()
			retry++
			if handleErr := t.handleSegmentFailure(ctx, hostFromURL(usedURL), retry, seg); handleErr != nil {
				return handleErr
			}
			continue
		}
		if resp.StatusCode == http.StatusOK {
			// 分段 Range 被服务端忽略返回完整 200 OK：安全关闭本次请求，回退到 1 并发从头顺序读取当前唯一响应或报错保护
			_ = resp.Body.Close()
			return t.fallbackToSingleConnectionIfIgnoredRange(ctx, cur)
		}
		if resp.StatusCode != http.StatusPartialContent {
			_ = resp.Body.Close()
			retry++
			if handleErr := t.handleSegmentFailure(ctx, hostFromURL(usedURL), retry, seg); handleErr != nil {
				return handleErr
			}
			continue
		}

		// 校验并发流返回的总长和 ETag 一致（防止途中源站文件更新）
		if respETag := strings.TrimSpace(resp.Header.Get("ETag")); t.etag != "" && respETag != "" && respETag != t.etag {
			_ = resp.Body.Close()
			return fmt.Errorf("%w：下载过程中服务端 ETag 发生变化", ErrDownloadFailed)
		}
		if sOff, _, total, ok := parseContentRange(resp.Header.Get("Content-Range")); !ok || sOff != cur || (t.totalSize > 0 && total != t.totalSize) {
			_ = resp.Body.Close()
			return fmt.Errorf("%w：分段响应 Content-Range 校验异常", ErrDownloadFailed)
		}

		// 正常读取该段直到到达 seg.End 或遇到断开
		streamErr := t.streamSegmentBody(ctx, segCtx, seg, resp.Body, buf)
		_ = resp.Body.Close()
		if streamErr == nil {
			if t.isSegYielded(seg) {
				return errWorkerYield
			}
			retry = 0
			// 若确实完成 seg.End，外层循环下一次检查 cur >= end 就会安全退出
			continue
		}
		if ctx.Err() != nil || epochCtx.Err() != nil {
			return nil
		}
		if t.isSegYielded(seg) {
			return errWorkerYield
		}
		retry++
		if handleErr := t.handleSegmentFailure(ctx, hostFromURL(usedURL), retry, seg); handleErr != nil {
			return handleErr
		}
	}
}

func (t *Task) streamSegmentBody(ctx, epochCtx context.Context, seg *runtimeSegment, body io.ReadCloser, buf []byte) error {
	seg.lastAt = time.Now()
	seg.lastBytes = 0

	for {
		if ctx.Err() != nil || epochCtx.Err() != nil {
			return nil
		}
		n, readErr := t.readWithIdle(epochCtx, body, buf)
		if n > 0 {
			// 先持锁读取最新 seg.End，并登记 inflightEnd，防止劈半协程切入正在写入的缓冲末尾
			t.mu.Lock()
			localCur := seg.Current
			avail := seg.End - localCur
			if avail <= 0 {
				seg.State = SegmentDone
				seg.speedBps = 0
				t.mu.Unlock()
				return nil
			}
			toWrite := n
			hitEnd := false
			if int64(toWrite) >= avail {
				toWrite = int(avail)
				hitEnd = true
			}
			seg.inflightEnd = localCur + int64(toWrite)
			t.mu.Unlock()

			if waitErr := t.limiter.WaitN(epochCtx, toWrite); waitErr != nil {
				t.mu.Lock()
				seg.inflightEnd = seg.Current
				t.mu.Unlock()
				return waitErr
			}

			if werr := t.partFile.WriteAt(buf[:toWrite], localCur); werr != nil {
				t.mu.Lock()
				seg.inflightEnd = seg.Current
				t.mu.Unlock()
				return werr
			}

			t.mu.Lock()
			seg.Current = localCur + int64(toWrite)
			seg.inflightEnd = seg.Current
			if seg.Current >= seg.End || hitEnd {
				seg.State = SegmentDone
				seg.speedBps = 0
			} else {
				seg.lastBytes += int64(toWrite)
				if elapsed := time.Since(seg.lastAt).Seconds(); elapsed >= 0.5 {
					seg.speedBps = int64(float64(seg.lastBytes) / elapsed)
					seg.lastAt = time.Now()
					seg.lastBytes = 0
				}
			}
			t.bytesSinceFl += int64(toWrite)
			needFlush := t.bytesSinceFl >= t.opts.MetaFlushBytes
			t.mu.Unlock()

			t.speed.Add(int64(toWrite))
			if needFlush {
				t.saveMetaSnapshot()
			}
			if hitEnd {
				return nil
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				t.mu.Lock()
				done := seg.Current >= seg.End
				if done {
					seg.State = SegmentDone
				}
				t.mu.Unlock()
				if done {
					return nil
				}
				return io.ErrUnexpectedEOF
			}
			return readErr
		}
	}
}

func (t *Task) fallbackToSingleConnectionIfIgnoredRange(ctx context.Context, cur int64) error {
	// 当原本以为支持 Range、但分段请求被服务端返回 200 OK 忽略时，安全退回到仅第 1 段顺序拉取全文件
	if cur != 0 {
		return fmt.Errorf("%w：服务端忽略分段请求返回 200 OK", ErrDownloadFailed)
	}
	t.mu.Lock()
	t.activeLimit = 1
	t.acceptsRanges = false
	t.mu.Unlock()
	req, err := t.newRequest(ctx, http.MethodGet, t.currentSourceURL())
	if err != nil {
		return err
	}
	resp, err := t.router.Client().Do(req)
	if err != nil {
		return err
	}
	return t.runSingleStream(ctx, resp)
}

func (t *Task) isSegYielded(seg *runtimeSegment) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return seg.yielded
}

func (t *Task) shrinkExcessWorkersLocked(preferYield *runtimeSegment) bool {
	var active []*runtimeSegment
	selfYield := false
	for _, s := range t.segments {
		if s.State == SegmentActive && !s.yielded {
			active = append(active, s)
		}
	}
	if len(active) <= t.activeLimit {
		return false
	}

	if preferYield != nil && preferYield.State == SegmentActive && !preferYield.yielded {
		preferYield.yielded = true
		if preferYield.cancel != nil {
			preferYield.cancel()
		}
		selfYield = true
		filtered := active[:0]
		for _, s := range active {
			if s != preferYield {
				filtered = append(filtered, s)
			}
		}
		active = filtered
	}

	// 若活跃并发仍高于上限，优先撤下速率最低的超额分段，使活跃连接数立刻回落到 activeLimit 以内。
	for len(active) > t.activeLimit {
		slowIdx := 0
		for i := 1; i < len(active); i++ {
			if active[i].speedBps < active[slowIdx].speedBps {
				slowIdx = i
			}
		}
		victim := active[slowIdx]
		victim.yielded = true
		if victim.cancel != nil {
			victim.cancel()
		}
		active = append(active[:slowIdx], active[slowIdx+1:]...)
	}
	return selfYield
}

func (t *Task) handleSegmentFailure(ctx context.Context, host string, retry int, seg *runtimeSegment) error {
	ip, _ := t.router.CurrentIP(host)
	if switched, newIP := t.router.ReportFailure(host, ip); switched {
		t.router.CloseIdleConnections()
		t.emit(Event{
			Event:      "prefer_ip",
			Host:       host,
			SelectedIP: newIP,
			Reason:     "node_failover",
		})
	}

	if t.failWindow.Record() {
		t.mu.Lock()
		if t.activeLimit > 1 {
			t.activeLimit = max(1, t.activeLimit/2)
		}
		t.lastDecayAt = time.Now()
		newLimit := t.activeLimit
		selfYield := t.shrinkExcessWorkersLocked(seg)
		t.mu.Unlock()
		t.emit(Event{
			Event:          "rate_decay",
			MaxConnections: newLimit,
			Reason:         "consecutive_errors",
		})
		if selfYield {
			return errWorkerYield
		}
	} else {
		// 若此前已处于降级后的超额状态，当前报错协程主动让出槽位。
		t.mu.Lock()
		selfYield := t.shrinkExcessWorkersLocked(seg)
		t.mu.Unlock()
		if selfYield {
			return errWorkerYield
		}
	}

	if retry <= maxSegmentRetry {
		backoff := time.Duration(1<<(retry-1)) * 300 * time.Millisecond
		if backoff > 2*time.Second {
			backoff = 2 * time.Second
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		return nil
	}

	// 单源重试耗尽，尝试切备用镜像源
	if t.switchToNextMirror() {
		t.restartEpoch()
		return nil
	}
	return fmt.Errorf("%w：分段连续失败超过上限", ErrDownloadFailed)
}

func (t *Task) acquireSegmentLocked() (assigned *runtimeSegment, stolenFrom int, stolenSeg *Segment) {
	// 优先分配 Pending 状态的段
	for _, seg := range t.segments {
		if seg.State == SegmentPending && seg.Current < seg.End {
			seg.State = SegmentActive
			seg.inflightEnd = seg.Current
			return seg, 0, nil
		}
	}

	// 队列空时，扫描活跃段中未下载（含未写盘边界）剩余最多的段进行对半劈分
	var victimIdx = -1
	var maxRem int64
	for i, seg := range t.segments {
		if seg.State != SegmentActive {
			continue
		}
		base := seg.Current
		if seg.inflightEnd > base {
			base = seg.inflightEnd
		}
		rem := seg.End - base
		if rem > t.opts.MinSplitBytes && rem > maxRem {
			maxRem = rem
			victimIdx = i
		}
	}
	if victimIdx < 0 {
		return nil, 0, nil
	}

	victim := t.segments[victimIdx]
	base := victim.Current
	if victim.inflightEnd > base {
		base = victim.inflightEnd
	}
	rem := victim.End - base
	half := (rem / 2) &^ 4095
	if half < 4096 {
		half = rem / 2
	}
	mid := base + half
	if mid <= base || mid >= victim.End {
		return nil, 0, nil
	}

	oldEnd := victim.End
	victim.End = mid

	newSeg := &runtimeSegment{
		Segment: Segment{
			ID:      t.nextSegID,
			Start:   mid,
			Current: mid,
			End:     oldEnd,
			State:   SegmentActive,
		},
		inflightEnd: mid,
		stolen:      true,
	}
	t.nextSegID++

	// 紧跟在原段后面插入切片，保持分段列表物理顺序连续
	updated := make([]*runtimeSegment, 0, len(t.segments)+1)
	updated = append(updated, t.segments[:victimIdx+1]...)
	updated = append(updated, newSeg)
	updated = append(updated, t.segments[victimIdx+1:]...)
	t.segments = updated

	copySeg := newSeg.Segment
	return newSeg, victim.ID, &copySeg
}

func (t *Task) releaseSegmentPending(seg *runtimeSegment) {
	t.mu.Lock()
	defer t.mu.Unlock()
	seg.cancel = nil
	seg.yielded = false
	if seg.Current >= seg.End {
		seg.State = SegmentDone
	} else {
		seg.State = SegmentPending
	}
	seg.speedBps = 0
}

func (t *Task) resetActiveToPending(keepActive *runtimeSegment) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, seg := range t.segments {
		if seg == keepActive {
			continue
		}
		seg.cancel = nil
		seg.yielded = false
		if seg.Current >= seg.End {
			seg.State = SegmentDone
		} else {
			seg.State = SegmentPending
		}
		seg.speedBps = 0
	}
}

func (t *Task) isAllDone() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.segments) == 0 {
		return false
	}
	for _, seg := range t.segments {
		if seg.Current < seg.End || seg.State != SegmentDone {
			return false
		}
	}
	return true
}

func (t *Task) openRangeStream(ctx context.Context, rawURL string, start, end int64) (*http.Response, error) {
	req, err := t.newRequest(ctx, http.MethodGet, rawURL)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	return t.router.Client().Do(req)
}

func (t *Task) newRequest(ctx context.Context, method, rawURL string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range t.opts.Headers {
		req.Header.Set(k, v)
	}
	if t.opts.UserAgent != "" && req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", t.opts.UserAgent)
	}
	req.Header.Set("Accept-Encoding", "identity")
	return req, nil
}

func (t *Task) readWithIdle(ctx context.Context, r io.Reader, buf []byte) (int, error) {
	type res struct {
		n   int
		err error
	}
	ch := make(chan res, 1)
	go func() {
		n, err := r.Read(buf)
		ch <- res{n: n, err: err}
	}()
	timer := time.NewTimer(t.opts.ReadIdleTimeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-timer.C:
		return 0, fmt.Errorf("读取超时 (%s 无数据)", t.opts.ReadIdleTimeout)
	case out := <-ch:
		return out.n, out.err
	}
}

func (t *Task) runMonitorLoop(ctx context.Context, startedAt time.Time) {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()

	lowSpeedSince := time.Time{}
	lastMetaAt := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			dl, total, active := t.progressSnapshot()
			t.emitProgress(dl, total, active)

			if time.Since(lastMetaAt) >= t.opts.MetaFlushInterval {
				t.saveMetaSnapshot()
				lastMetaAt = time.Now()
			}

			// 观察期满后检查是否触发 CF 轻量抽样优选
			spd := t.speed.SpeedBps()
			t.mu.Lock()
			srvHdr := t.serverHeader
			t.mu.Unlock()
			if t.opts.AutoPreferCF && !t.router.UsesProxy() && !t.cfProbeDone && time.Since(startedAt) >= t.opts.AutoPreferObserveDelay {
				t.cfProbeDone = true
				if strings.Contains(strings.ToLower(srvHdr), "cloudflare") && spd < t.opts.AutoPreferLowSpeedBps {
					curURL := t.currentSourceURL()
					if bestIP, bps, ok := t.router.ProbeAndApplyCF(ctx, curURL, t.opts.Headers); ok {
						t.emit(Event{
							Event:         "prefer_ip",
							Host:          hostFromURL(curURL),
							SelectedIP:    bestIP,
							ProbeSpeedBps: bps,
							Reason:        "low_initial_speed",
						})
						t.restartEpoch()
						lowSpeedSince = time.Time{}
						continue
					}
				}
			}

			// 降级后的稳态探测恢复（AIMD）：连续稳定无新报错且有有效吞吐时逐步恢复 1 个并发槽位。
			lastFailAt := t.failWindow.LastFailureAt()
			t.mu.Lock()
			canRecover := t.acceptsRanges && t.activeLimit < t.ceilingLimit && t.fatalErr == nil &&
				!t.lastDecayAt.IsZero() && time.Since(t.lastDecayAt) >= t.recoverInterval &&
				(lastFailAt.IsZero() || time.Since(lastFailAt) >= t.recoverQuietPeriod) && spd > 0
			var recoveredLimit int
			if canRecover {
				t.activeLimit = min(t.ceilingLimit, t.activeLimit+1)
				t.lastDecayAt = time.Now()
				recoveredLimit = t.activeLimit
			}
			t.mu.Unlock()
			if recoveredLimit > 0 {
				t.emit(Event{
					Event:          "rate_recover",
					MaxConnections: recoveredLimit,
					Reason:         "stable_window",
				})
				t.wake()
			}

			// 检查是否主源持续低于备用源切换门槛
			if len(t.sources) > 1 && spd > 0 && spd < t.opts.FallbackLowSpeedBps {
				if lowSpeedSince.IsZero() {
					lowSpeedSince = time.Now()
				} else if time.Since(lowSpeedSince) >= t.opts.FallbackLowSpeedWindow {
					if t.switchToNextMirror() {
						lowSpeedSince = time.Time{}
						t.restartEpoch()
					}
				}
			} else {
				lowSpeedSince = time.Time{}
			}
		}
	}
}

func (t *Task) progressSnapshot() (downloaded, total int64, active int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	total = t.totalSize
	for _, s := range t.segments {
		downloaded += s.Current - s.Start
		if s.State == SegmentActive {
			active++
		}
	}
	return downloaded, total, active
}

func (t *Task) emitProgress(downloaded, total int64, active int) {
	spd := t.speed.SpeedBps()
	var eta int64
	if spd > 0 && total > downloaded {
		eta = (total - downloaded) / spd
	}
	t.mu.Lock()
	maxC := t.activeLimit
	snaps := make([]SegmentSnapshot, 0, len(t.segments))
	for _, s := range t.segments {
		snaps = append(snaps, SegmentSnapshot{
			ID:       s.ID,
			Start:    s.Start,
			Current:  s.Current,
			End:      s.End,
			SpeedBps: s.speedBps,
			State:    s.State,
			Stolen:   s.stolen,
		})
	}
	t.mu.Unlock()

	ip, _ := t.router.CurrentIP(hostFromURL(t.currentSourceURL()))
	t.emit(Event{
		Event:             "progress",
		DownloadedBytes:   downloaded,
		TotalBytes:        total,
		Percent:           calcPercent(downloaded, total),
		SpeedBps:          spd,
		ActiveConnections: active,
		MaxConnections:    maxC,
		ETASec:            eta,
		SelectedIP:        ip,
		Segments:          snaps,
	})
}

func (t *Task) emit(ev Event) {
	if t.opts.OnEvent == nil {
		return
	}
	if ev.SourceID == "" && t.opts.SourceID != "" {
		ev.SourceID = t.opts.SourceID
	}
	ev.Timestamp = time.Now().UTC().Format(time.RFC3339)
	t.opts.OnEvent(ev)
}

func (t *Task) saveMetaSnapshot() {
	t.mu.Lock()
	if !t.acceptsRanges || t.totalSize <= 0 || !IsStrongETag(t.etag) || len(t.segments) == 0 {
		t.mu.Unlock()
		return
	}
	segs := make([]Segment, 0, len(t.segments))
	for _, s := range t.segments {
		segs = append(segs, s.Segment)
	}
	meta := &MetaFile{
		ETag:          t.etag,
		TotalSize:     t.totalSize,
		AcceptsRanges: true,
		Segments:      segs,
	}
	if t.opts.SourceID != "" {
		meta.SourceID = t.opts.SourceID
	} else {
		meta.URL = t.sources[0]
	}
	t.bytesSinceFl = 0
	t.lastMetaFlush = time.Now()
	t.mu.Unlock()

	_ = SaveMetaAtomic(t.opts.OutputPath, meta)
}

func (t *Task) currentSourceURL() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sources[t.activeSourceIdx%len(t.sources)]
}

func (t *Task) currentURLGen() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.urlGen
}

func (t *Task) matchesResumeIdentity(loaded *MetaFile) bool {
	if loaded == nil {
		return false
	}
	if t.opts.SourceID != "" {
		return loaded.SourceID != "" && loaded.SourceID == t.opts.SourceID
	}
	return loaded.SourceID == "" && t.samePrimaryOrMirror(loaded.URL)
}

func (t *Task) samePrimaryOrMirror(savedURL string) bool {
	if savedURL == "" {
		return false
	}
	for _, u := range t.sources {
		if u == savedURL {
			return true
		}
	}
	return false
}

func (t *Task) verifyRefreshedURL(ctx context.Context, newURL string) error {
	if t.totalSize <= 0 || !IsStrongETag(t.etag) {
		return nil
	}
	resp, err := t.openRangeStream(ctx, newURL, 0, 0)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrURLRefreshUnavailable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("%w：刷新后的新链接仍返回 HTTP %d", ErrURLRefreshUnavailable, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w：刷新后的新链接返回 HTTP %d", ErrDownloadFailed, resp.StatusCode)
	}
	respETag := strings.TrimSpace(resp.Header.Get("ETag"))
	if !IsStrongETag(respETag) || respETag != t.etag {
		return fmt.Errorf("%w：刷新后的新链接指向不同文件版本", ErrDownloadFailed)
	}
	if resp.StatusCode == http.StatusPartialContent {
		if _, _, total, ok := parseContentRange(resp.Header.Get("Content-Range")); ok && total != t.totalSize {
			return fmt.Errorf("%w：刷新后的新链接指向不同文件版本", ErrDownloadFailed)
		}
	} else if resp.ContentLength > 0 && resp.ContentLength != t.totalSize {
		return fmt.Errorf("%w：刷新后的新链接指向不同文件版本", ErrDownloadFailed)
	}
	return nil
}

func (t *Task) refreshSourceURL(ctx context.Context, failedGen uint64, expiredURL string) error {
	t.refreshMu.Lock()
	defer t.refreshMu.Unlock()

	t.mu.Lock()
	if t.urlGen != failedGen {
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()

	if t.opts.RefreshURL == nil {
		return ErrURLRefreshUnavailable
	}
	newURL, err := t.opts.RefreshURL(ctx, expiredURL)
	if err != nil || newURL == "" {
		return fmt.Errorf("%w: %v", ErrURLRefreshUnavailable, err)
	}

	// 直接发 1 字节探测校验新链接可用且指向同一资源（不递归调用 doProbeRequest 避免 refreshMu 重入死锁）。
	if verr := t.verifyRefreshedURL(ctx, newURL); verr != nil {
		return verr
	}

	t.mu.Lock()
	t.sources[t.activeSourceIdx] = newURL
	t.urlGen++
	t.mu.Unlock()

	t.emit(Event{Event: "url_refreshed", URL: newURL})
	return nil
}

func (t *Task) switchToNextMirror() bool {
	t.mu.Lock()
	if t.activeSourceIdx+1 >= len(t.sources) {
		t.mu.Unlock()
		return false
	}
	nextIdx := t.activeSourceIdx + 1
	nextURL := t.sources[nextIdx]
	t.mu.Unlock()

	// 若已知原总大小与 ETag，切换前先验证备用源是否一致
	if t.totalSize > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), t.opts.ConnectTimeout)
		probe, err := t.doHeadOrTinyProbe(ctx, nextURL)
		cancel()
		if err != nil {
			return false
		}
		if probe.TotalSize > 0 && probe.TotalSize != t.totalSize {
			return false
		}
		if IsStrongETag(t.etag) && IsStrongETag(probe.ETag) && probe.ETag != t.etag {
			return false
		}
	}

	t.mu.Lock()
	t.activeSourceIdx = nextIdx
	t.urlGen++
	t.mu.Unlock()

	t.emit(Event{Event: "mirror_switch", URL: nextURL, Reason: "primary_unavailable_or_slow"})
	return true
}

func (t *Task) startEpoch(parent context.Context) (context.Context, context.CancelFunc, uint64) {
	t.epochMu.Lock()
	defer t.epochMu.Unlock()
	epochCtx, cancel := context.WithCancel(parent)
	t.epochCancel = cancel
	t.epochGen++
	return epochCtx, cancel, t.epochGen
}

func (t *Task) restartEpoch() {
	t.epochMu.Lock()
	cancel := t.epochCancel
	t.epochMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (t *Task) wake() {
	select {
	case t.notifyCh <- struct{}{}:
	default:
	}
}

// DefaultOutputFilename 从 URL 路径推导合理的默认保存文件名。
func DefaultOutputFilename(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "download.bin"
	}
	name := path.Base(u.Path)
	if name == "" || name == "." || name == "/" {
		return "download.bin"
	}
	return filepath.Base(name)
}

func hostFromURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

func parseContentRange(hdr string) (start, end, total int64, ok bool) {
	// 格式示例: bytes 0-1023/144888537 或 bytes 0-1023/*
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(strings.ToLower(hdr), "bytes ") {
		return 0, 0, 0, false
	}
	rest := strings.TrimSpace(hdr[6:])
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[1] == "*" {
		return 0, 0, 0, false
	}
	total, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err != nil || total <= 0 {
		return 0, 0, 0, false
	}
	bounds := strings.SplitN(strings.TrimSpace(parts[0]), "-", 2)
	if len(bounds) != 2 {
		return 0, 0, 0, false
	}
	start, err1 := strconv.ParseInt(strings.TrimSpace(bounds[0]), 10, 64)
	end, err2 := strconv.ParseInt(strings.TrimSpace(bounds[1]), 10, 64)
	if err1 != nil || err2 != nil || start < 0 || end < start || end >= total {
		return 0, 0, 0, false
	}
	return start, end, total, true
}

func calcPercent(dl, total int64) float64 {
	if total <= 0 {
		return 0
	}
	p := float64(dl) * 100 / float64(total)
	if p > 100 {
		p = 100
	}
	return float64(int(p*10)) / 10
}
