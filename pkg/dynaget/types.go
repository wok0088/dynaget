package dynaget

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultMaxConnections 为默认最大并发连接数（参考 NDM 推荐值）。
	DefaultMaxConnections = 8
	// MinConnections 与 MaxAllowedConnections 限定并发调节边界。
	MinConnections        = 1
	MaxAllowedConnections = 32
	// DefaultMinSplitBytes 为动态对半劈的最小剩余字节阈值（2 MiB）。
	DefaultMinSplitBytes int64 = 2 << 20
	// DefaultMetaFlushBytes 与 DefaultMetaFlushInterval 控制元数据刷盘粒度。
	DefaultMetaFlushBytes    int64 = 512 << 10
	DefaultMetaFlushInterval       = time.Second
	// DefaultConnectTimeout 与 DefaultReadIdleTimeout 控制单段建连与空闲读超时。
	DefaultConnectTimeout  = 15 * time.Second
	DefaultReadIdleTimeout = 20 * time.Second
	// DefaultAutoPreferLowSpeedBps 为触发 CF 轻量优选的初始低速门槛（500 KiB/s）。
	DefaultAutoPreferLowSpeedBps int64 = 500 << 10
	// DefaultFallbackLowSpeedBps 与 DefaultFallbackLowSpeedWindow 控制慢速切备用源阈值。
	DefaultFallbackLowSpeedBps    int64 = 150 << 10
	DefaultFallbackLowSpeedWindow       = 15 * time.Second
	// DefaultFallbackProbeInterval 为等待判断备用源或 CF 抽样触发的观察窗口。
	DefaultAutoPreferObserveDelay = 3 * time.Second
	// DefaultURLRefreshStdinTimeout 为 CLI 管道等待父进程提供新下载链接的默认超时时间。
	DefaultURLRefreshStdinTimeout = 30 * time.Second
)

var (
	// ErrInvalidConfig 表示调用参数不合法。
	ErrInvalidConfig = errors.New("下载参数无效")
	// ErrChecksumMismatch 表示完成后文件 SHA-256 与预期摘要不一致。
	ErrChecksumMismatch = errors.New("文件 SHA-256 校验不一致")
	// ErrDownloadFailed 表示全部通道与重试耗尽后仍无法完成下载。
	ErrDownloadFailed = errors.New("下载失败")
	// ErrURLRefreshUnavailable 表示收到 401/403 但未配置链接刷新回调或刷新失败。
	ErrURLRefreshUnavailable = errors.New("下载链接已过期且无法刷新")
)

// RefreshURLFunc 在遇到 401/403 时由调用方提供新的可用下载链接。
type RefreshURLFunc func(ctx context.Context, expiredURL string) (string, error)

// EventHandler 接收下载生命周期内的进度和关键状态事件。
type EventHandler func(event Event)

// SegmentState 描述单个分段区间的持久化与运行状态。
type SegmentState string

const (
	SegmentPending SegmentState = "pending"
	SegmentActive  SegmentState = "active"
	SegmentDone    SegmentState = "done"
)

// Segment 表示半开区间 [Start, End) 的分段与当前已落盘偏移 Current。
type Segment struct {
	ID      int          `json:"id"`
	Start   int64        `json:"start"`
	Current int64        `json:"current"`
	End     int64        `json:"end"`
	State   SegmentState `json:"state"`
}

// Remaining 返回该分段尚未写入磁盘的字节数。
func (s Segment) Remaining() int64 {
	if s.Current >= s.End {
		return 0
	}
	return s.End - s.Current
}

// MetaFile 为 .part.meta 持久化结构，用于断网、主动取消或崩溃后零浪费恢复。
type MetaFile struct {
	URL           string    `json:"url,omitempty"`
	SourceID      string    `json:"source_id,omitempty"`
	ETag          string    `json:"etag"`
	TotalSize     int64     `json:"total_size"`
	AcceptsRanges bool      `json:"accepts_ranges"`
	UpdatedAtUnix int64     `json:"updated_at_unix"`
	Segments      []Segment `json:"segments"`
}

// NodeCacheEntry 记录特定域名最近验证通过的高速节点 IP 缓存。
type NodeCacheEntry struct {
	Host           string   `json:"host"`
	PreferredIPs   []string `json:"preferred_ips"`
	LastSpeedBps   int64    `json:"last_speed_bps"`
	VerifiedAtUnix int64    `json:"verified_at_unix"`
}

// Options 定义一次下载任务的配置项。
type Options struct {
	URL            string
	SourceID       string
	MirrorURLs     []string
	OutputPath     string
	MaxConnections int
	MinSplitBytes  int64
	RateLimitBps   int64
	Force          bool
	ExpectedSHA256 string

	// 网络与节点路由参数
	ResolveMap     map[string][]string
	ProxyURL       string
	UserAgent      string
	Headers        map[string]string
	ForceHTTP1     *bool
	AutoPreferCF   bool
	PreferCacheDir string

	// 定时与阈值参数（零值时应用默认值）
	ConnectTimeout         time.Duration
	ReadIdleTimeout        time.Duration
	MetaFlushBytes         int64
	MetaFlushInterval      time.Duration
	AutoPreferLowSpeedBps  int64
	AutoPreferObserveDelay time.Duration
	FallbackLowSpeedBps    int64
	FallbackLowSpeedWindow time.Duration

	// 回调
	RefreshURL RefreshURLFunc
	OnEvent    EventHandler

	// 测试与探测高级配置（常规场景保持零值即可）
	ProbeCIDRs        []string
	ProbeSampleCount  int
	ProbeTopCount     int
	ProbeRangeBytes   int64
	DisableHTTP2Probe bool
	TLSClientConfig   *tls.Config
	TestTransport     http.RoundTripper
}

// ResolveOutputPath 根据下载地址与用户指定路径补全最终保存文件路径。
func ResolveOutputPath(rawURL, outPath string) string {
	outPath = strings.TrimSpace(outPath)
	if outPath == "" {
		return DefaultOutputFilename(rawURL)
	}
	if strings.HasSuffix(outPath, "/") || strings.HasSuffix(outPath, string(os.PathSeparator)) {
		return filepath.Join(outPath, DefaultOutputFilename(rawURL))
	}
	if info, err := os.Stat(outPath); err == nil && info.IsDir() {
		return filepath.Join(outPath, DefaultOutputFilename(rawURL))
	}
	return outPath
}

// Normalize 填充默认配置并校验核心字段合法性。
func (o *Options) Normalize() error {
	o.URL = strings.TrimSpace(o.URL)
	o.SourceID = strings.TrimSpace(o.SourceID)
	if o.URL == "" {
		return errors.New("下载地址不能为空")
	}
	o.OutputPath = ResolveOutputPath(o.URL, o.OutputPath)
	if o.MaxConnections <= 0 {
		o.MaxConnections = DefaultMaxConnections
	}
	if o.MaxConnections < MinConnections {
		o.MaxConnections = MinConnections
	}
	if o.MaxConnections > MaxAllowedConnections {
		o.MaxConnections = MaxAllowedConnections
	}
	if o.MinSplitBytes <= 0 {
		o.MinSplitBytes = DefaultMinSplitBytes
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = DefaultConnectTimeout
	}
	if o.ReadIdleTimeout <= 0 {
		o.ReadIdleTimeout = DefaultReadIdleTimeout
	}
	if o.MetaFlushBytes <= 0 {
		o.MetaFlushBytes = DefaultMetaFlushBytes
	}
	if o.MetaFlushInterval <= 0 {
		o.MetaFlushInterval = DefaultMetaFlushInterval
	}
	if o.AutoPreferLowSpeedBps <= 0 {
		o.AutoPreferLowSpeedBps = DefaultAutoPreferLowSpeedBps
	}
	if o.AutoPreferObserveDelay <= 0 {
		o.AutoPreferObserveDelay = DefaultAutoPreferObserveDelay
	}
	if o.FallbackLowSpeedBps <= 0 {
		o.FallbackLowSpeedBps = DefaultFallbackLowSpeedBps
	}
	if o.FallbackLowSpeedWindow <= 0 {
		o.FallbackLowSpeedWindow = DefaultFallbackLowSpeedWindow
	}
	if o.ForceHTTP1 == nil {
		v := true
		o.ForceHTTP1 = &v
	}
	if o.UserAgent == "" {
		o.UserAgent = "dynaget/0.1"
	}
	if o.ProbeSampleCount <= 0 {
		o.ProbeSampleCount = 36
	}
	if o.ProbeTopCount <= 0 {
		o.ProbeTopCount = 6
	}
	if o.ProbeRangeBytes <= 0 {
		o.ProbeRangeBytes = 256 << 10
	}
	return nil
}

// SegmentSnapshot 描述某条活跃分段的实时进展，供终端 UI 和事件读取。
type SegmentSnapshot struct {
	ID       int          `json:"id"`
	Start    int64        `json:"start"`
	Current  int64        `json:"current"`
	End      int64        `json:"end"`
	SpeedBps int64        `json:"speed_bps"`
	State    SegmentState `json:"state"`
	Stolen   bool         `json:"stolen,omitempty"`
}

// Event 为向外投递的进度与关键状态事件，可直接序列化为 --json 单行输出。
type Event struct {
	Timestamp         string            `json:"ts"`
	Event             string            `json:"event"`
	URL               string            `json:"url,omitempty"`
	SourceID          string            `json:"source_id,omitempty"`
	Status            int               `json:"status,omitempty"`
	Path              string            `json:"path,omitempty"`
	ETag              string            `json:"etag,omitempty"`
	AcceptRanges      bool              `json:"accept_ranges,omitempty"`
	Server            string            `json:"server,omitempty"`
	Proxy             string            `json:"proxy,omitempty"`
	Host              string            `json:"host,omitempty"`
	SelectedIP        string            `json:"selected_ip,omitempty"`
	Reason            string            `json:"reason,omitempty"`
	ProbeSpeedBps     int64             `json:"probe_speed_bps,omitempty"`
	Cached            bool              `json:"cached,omitempty"`
	DownloadedBytes   int64             `json:"downloaded_bytes,omitempty"`
	TotalBytes        int64             `json:"total_bytes,omitempty"`
	Percent           float64           `json:"percent,omitempty"`
	SpeedBps          int64             `json:"speed_bps,omitempty"`
	ActiveConnections int               `json:"active_connections,omitempty"`
	MaxConnections    int               `json:"max_connections,omitempty"`
	ETASec            int64             `json:"eta_sec,omitempty"`
	FromWorker        int               `json:"from_worker,omitempty"`
	ToWorker          int               `json:"to_worker,omitempty"`
	NewStart          int64             `json:"new_start,omitempty"`
	NewEnd            int64             `json:"new_end,omitempty"`
	SHA256            string            `json:"sha256,omitempty"`
	DurationMs        int64             `json:"duration_ms,omitempty"`
	Error             string            `json:"error,omitempty"`
	Segments          []SegmentSnapshot `json:"segments,omitempty"`
}

// Result 记录一次下载调用的汇总结果。
type Result struct {
	OutputPath      string `json:"output_path"`
	TotalBytes      int64  `json:"total_bytes"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
	ResumedBytes    int64  `json:"resumed_bytes"`
	ETag            string `json:"etag"`
	SHA256          string `json:"sha256"`
	SelectedIP      string `json:"selected_ip"`
	ActiveSourceURL string `json:"active_source_url"`
	Duration        time.Duration
}
