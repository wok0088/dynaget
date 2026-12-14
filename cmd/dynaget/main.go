package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/wok0088/dynaget/pkg/dynaget"
)

// 版本信息可在构建阶段通过 -ldflags "-X main.version=... -X main.commit=... -X main.date=..." 注入。
var (
	version = "0.1.1"
	commit  = ""
	date    = ""
)

func resolvedVersionParts() (ver, rev, builtAt string, dirty bool) {
	ver = strings.TrimSpace(version)
	rev = strings.TrimSpace(commit)
	builtAt = strings.TrimSpace(date)

	if bi, ok := debug.ReadBuildInfo(); ok {
		// 若未通过 ldflags 注入具体 commit（如 go install ...@vX.Y.Z / @main），优先展示模块版本。
		if mv := strings.TrimSpace(bi.Main.Version); mv != "" && mv != "(devel)" && rev == "" {
			ver = mv
		}
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				if rev == "" && len(s.Value) >= 7 {
					rev = s.Value[:7]
				}
			case "vcs.time":
				if builtAt == "" {
					builtAt = s.Value
				}
			case "vcs.modified":
				dirty = s.Value == "true"
			}
		}
	}

	if ver == "" {
		ver = "dev"
	} else if ver != "dev" && !strings.HasPrefix(ver, "v") {
		ver = "v" + ver
	}
	return ver, rev, builtAt, dirty
}

func displayVersion() string {
	ver, _, _, _ := resolvedVersionParts()
	return ver
}

func formatVersionOutput() string {
	ver, rev, builtAt, dirty := resolvedVersionParts()
	var extras []string
	if rev != "" {
		if dirty && !strings.HasSuffix(rev, "-dirty") {
			rev += "-dirty"
		}
		extras = append(extras, "commit "+rev)
	}
	if builtAt != "" {
		extras = append(extras, "built "+builtAt)
	}
	if len(extras) == 0 {
		return "dynaget " + ver
	}
	return fmt.Sprintf("dynaget %s (%s)", ver, strings.Join(extras, ", "))
}

// exitCode 定义命令行退出状态码。
const (
	exitOK       = 0
	exitErr      = 1
	exitCanceled = 130
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	code := runCLIWithInput(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	os.Exit(code)
}

// runCLI 解析命令行参数、执行下载任务并输出人类可读进度或 NDJSON 事件流。
func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runCLIWithInput(ctx, args, strings.NewReader(""), stdout, stderr)
}

type stdinLineResult struct {
	line string
	err  error
}

type stdinRefreshBroker struct {
	reqCh  chan chan stdinLineResult
	doneCh chan struct{}
	once   sync.Once
}

func newStdinRefreshBroker(stdin io.Reader) *stdinRefreshBroker {
	if stdin == nil {
		stdin = strings.NewReader("")
	}
	b := &stdinRefreshBroker{
		reqCh:  make(chan chan stdinLineResult),
		doneCh: make(chan struct{}),
	}
	go func() {
		reader := bufio.NewReader(stdin)
		for {
			select {
			case <-b.doneCh:
				return
			case replyCh := <-b.reqCh:
				line, err := reader.ReadString('\n')
				replyCh <- stdinLineResult{line: line, err: err}
			}
		}
	}()
	return b
}

func (b *stdinRefreshBroker) Close() {
	b.once.Do(func() {
		close(b.doneCh)
	})
}

func (b *stdinRefreshBroker) ReadFreshURL(ctx context.Context, timeout time.Duration) (string, error) {
	if timeout <= 0 {
		timeout = dynaget.DefaultURLRefreshStdinTimeout
	}
	replyCh := make(chan stdinLineResult, 1)
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-b.doneCh:
		return "", io.EOF
	case b.reqCh <- replyCh:
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	var res stdinLineResult
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-timer.C:
		return "", errors.New("等待标准输入提供新下载链接超时")
	case res = <-replyCh:
	}

	raw := strings.TrimSpace(res.line)
	if raw == "" {
		if res.err != nil {
			return "", fmt.Errorf("标准输入已关闭，无法刷新链接: %w", res.err)
		}
		return "", errors.New("标准输入返回了空的下载链接")
	}

	candidate := raw
	if strings.HasPrefix(raw, "{") {
		var payload struct {
			URL   string `json:"url"`
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(raw), &payload); err != nil {
			return "", fmt.Errorf("解析标准输入刷新 JSON 失败: %w", err)
		}
		if strings.TrimSpace(payload.Error) != "" {
			return "", errors.New(strings.TrimSpace(payload.Error))
		}
		candidate = strings.TrimSpace(payload.URL)
	}
	parsed, err := url.Parse(candidate)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", errors.New("标准输入提供的新下载链接格式无效")
	}
	return candidate, nil
}

// runCLIWithInput 支持显式注入标准输入流，用于 --refresh-url-stdin 子进程管道换链与单测验证。
func runCLIWithInput(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var (
		outputPath   string
		sourceID     string
		maxConns     = dynaget.DefaultMaxConnections
		minSplitStr  = "2M"
		limitStr     = "0"
		proxyURL     string
		expectedSHA  string
		userAgent    string
		cacheDir     string
		force        bool
		autoPrefer   bool
		noForceHTTP1 bool
		jsonOutput   bool
		refreshStdin bool
		plainOutput  bool
		noColor      bool
		showVersion  bool
	)

	resolveMap := make(map[string][]string)
	var mirrorURLs []string
	headers := make(map[string]string)

	fs := flag.NewFlagSet("dynaget", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		printUsage(stderr)
	}

	fs.StringVar(&outputPath, "o", "", "输出文件路径")
	fs.StringVar(&outputPath, "output", "", "输出文件路径")
	fs.StringVar(&sourceID, "source-id", "", "稳定资源标识（跨限时签名变更保留断点续传）")
	fs.IntVar(&maxConns, "n", dynaget.DefaultMaxConnections, "最大并发连接数 (1-32)")
	fs.StringVar(&minSplitStr, "min-split", "2M", "最小动态切分阈值")
	fs.StringVar(&limitStr, "limit", "0", "带宽限速（如 5M、500K、0 不限速）")
	fs.StringVar(&proxyURL, "proxy", "", "代理地址（http/https/socks5）")
	fs.StringVar(&expectedSHA, "sha256", "", "期望的 SHA-256 校验值")
	fs.StringVar(&userAgent, "A", "", "自定义 User-Agent")
	fs.StringVar(&userAgent, "user-agent", "", "自定义 User-Agent")
	fs.StringVar(&cacheDir, "cache-dir", "", "优选 IP 本地缓存目录")
	fs.BoolVar(&force, "force", false, "忽略断点缓存并重新下载")
	fs.BoolVar(&autoPrefer, "auto-prefer", false, "自动识别并探测 Cloudflare 优选 IP")
	fs.BoolVar(&noForceHTTP1, "no-force-http1", false, "允许协商 HTTP/2 而非强制 HTTP/1.1 多连接")
	fs.BoolVar(&jsonOutput, "json", false, "以 NDJSON 格式逐行输出结构化事件")
	fs.BoolVar(&refreshStdin, "refresh-url-stdin", false, "在 --json 模式下遇到 401/403 时从标准输入读取新下载链接")
	fs.BoolVar(&plainOutput, "plain", false, "关闭彩色多行仪表盘，仅输出单行进度日志")
	fs.BoolVar(&noColor, "no-color", false, "禁用 ANSI 终端颜色")
	fs.BoolVar(&showVersion, "v", false, "显示版本信息")
	fs.BoolVar(&showVersion, "version", false, "显示版本信息")

	fs.Func("resolve", "域名映射指定 IP（格式 host=ip1,ip2 或 host:port:ip）", func(val string) error {
		host, ips, err := parseResolveArg(val)
		if err != nil {
			return err
		}
		resolveMap[host] = append(resolveMap[host], ips...)
		return nil
	})
	fs.Func("mirror", "等效备用镜像 URL（可多次指定）", func(val string) error {
		val = strings.TrimSpace(val)
		if val == "" {
			return errors.New("mirror URL 不能为空")
		}
		mirrorURLs = append(mirrorURLs, val)
		return nil
	})
	addHeader := func(val string) error {
		idx := strings.IndexByte(val, ':')
		if idx <= 0 {
			return fmt.Errorf("无效 header 格式 %q，需为 Key: Value", val)
		}
		k := strings.TrimSpace(val[:idx])
		v := strings.TrimSpace(val[idx+1:])
		if k == "" {
			return fmt.Errorf("无效 header 名称 %q", val)
		}
		headers[k] = v
		return nil
	}
	fs.Func("H", "附加请求头（格式 Key: Value）", addHeader)
	fs.Func("header", "附加请求头（格式 Key: Value）", addHeader)

	normalizedArgs, positional := splitFlagsAndArgs(fs, args)
	if err := fs.Parse(normalizedArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitErr
	}
	positional = append(positional, fs.Args()...)

	if showVersion {
		fmt.Fprintln(stdout, formatVersionOutput())
		return exitOK
	}

	if refreshStdin && !jsonOutput {
		fmt.Fprintln(stderr, "错误: --refresh-url-stdin 必须与 --json 同时使用")
		return exitErr
	}

	if len(positional) == 0 {
		fmt.Fprintln(stderr, "错误: 请提供下载 URL")
		printUsage(stderr)
		return exitErr
	}
	targetURL := positional[0]
	outputPath = dynaget.ResolveOutputPath(targetURL, outputPath)

	minSplitBytes, err := parseByteSize(minSplitStr)
	if err != nil {
		fmt.Fprintf(stderr, "错误: --min-split 参数无效: %v\n", err)
		return exitErr
	}
	rateLimitBps, err := parseByteSize(limitStr)
	if err != nil {
		fmt.Fprintf(stderr, "错误: --limit 参数无效: %v\n", err)
		return exitErr
	}

	forceHTTP1 := !noForceHTTP1
	printer := newEventPrinter(stdout, stderr, printerConfig{
		jsonMode:  jsonOutput,
		plainMode: plainOutput,
		noColor:   noColor,
		targetURL: targetURL,
		outPath:   outputPath,
		maxConns:  maxConns,
	})
	defer printer.Close()

	var refreshFunc dynaget.RefreshURLFunc
	if refreshStdin {
		broker := newStdinRefreshBroker(stdin)
		defer broker.Close()
		trimmedSourceID := strings.TrimSpace(sourceID)
		refreshFunc = func(reqCtx context.Context, expiredURL string) (string, error) {
			printer.Handle(dynaget.Event{
				Timestamp: time.Now().UTC().Format(time.RFC3339),
				Event:     "need_url_refresh",
				URL:       expiredURL,
				SourceID:  trimmedSourceID,
			})
			return broker.ReadFreshURL(reqCtx, dynaget.DefaultURLRefreshStdinTimeout)
		}
	}

	opts := dynaget.Options{
		URL:            targetURL,
		SourceID:       sourceID,
		MirrorURLs:     mirrorURLs,
		OutputPath:     outputPath,
		MaxConnections: maxConns,
		MinSplitBytes:  minSplitBytes,
		RateLimitBps:   rateLimitBps,
		Force:          force,
		ExpectedSHA256: expectedSHA,
		ResolveMap:     resolveMap,
		ProxyURL:       proxyURL,
		UserAgent:      userAgent,
		Headers:        headers,
		ForceHTTP1:     &forceHTTP1,
		AutoPreferCF:   autoPrefer,
		PreferCacheDir: cacheDir,
		RefreshURL:     refreshFunc,
		OnEvent:        printer.Handle,
	}

	task, err := dynaget.NewTask(opts)
	if err != nil {
		printer.EmitError(targetURL, err)
		return exitErr
	}

	res, err := task.Run(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			printer.EnsureCanceled(targetURL, outputPath)
			return exitCanceled
		}
		printer.EnsureFailed(targetURL, err)
		return exitErr
	}

	printer.EnsureCompleted(res)
	return exitOK
}

// printUsage 输出简体中文帮助说明。
func printUsage(w io.Writer) {
	fmt.Fprintf(w, `dynaget %s - 动态分段 HTTP(S) 高速下载器

用法:
  dynaget [选项] <URL>

选项:
  -o, --output <路径>        指定输出文件路径（默认自动识别文件名或当前目录）
  --source-id <标识>         指定稳定资源标识（跨限时签名 URL 变更保留断点续传）
  -n <并发数>                最大并发连接数，范围 1-32（默认 8）
  --min-split <大小>         最小动态切分阈值，支持 K/M/G 后缀（默认 2M）
  --limit <速率>             限速，支持 K/M/G（例如 5M 或 500K，0 表示不限速）
  --resolve <映射>           指定域名解析 IP，格式 host=ip1,ip2 或 host:port:ip（可重复）
  --mirror <URL>             指定等效备用源 URL（可重复）
  --auto-prefer              开启 Cloudflare 识别与节点测速优选
  --cache-dir <目录>         指定优选节点缓存目录
  --proxy <URL>              指定代理地址（支持 http/https/socks5）
  --sha256 <摘要>            校验目标文件 SHA-256，不匹配则删除失败
  -H, --header <键值对>      附加自定义请求头（格式 "Key: Value"，可重复）
  -A, --user-agent <UA>      自定义 User-Agent
  --no-force-http1           不强制 HTTP/1.1，允许复用 HTTP/2 连接
  --force                    清理旧断点文件并重新下载
  --json                     启用 NDJSON 事件流输出（每行一个 JSON 对象）
  --refresh-url-stdin        配合 --json 在遇到 401/403 时输出 need_url_refresh 并从标准输入读入新 URL
  --plain                    关闭彩色多行仪表盘，改用简洁单行输出
  --no-color                 禁用终端颜色
  -v, --version              显示版本
  -h, --help                 显示此帮助
`, displayVersion())
}

// splitFlagsAndArgs 将穿插在位置参数前后的选项重排到前方，兼容 URL 在选项前或后的常见用法。
func splitFlagsAndArgs(fs *flag.FlagSet, args []string) (flagsPart, posPart []string) {
	type boolFlag interface {
		IsBoolFlag() bool
	}

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			posPart = append(posPart, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			posPart = append(posPart, arg)
			continue
		}

		name := strings.TrimPrefix(arg, "--")
		if len(name) == len(arg) {
			name = strings.TrimPrefix(arg, "-")
		}

		hasEq := false
		if eqIdx := strings.IndexByte(name, '='); eqIdx >= 0 {
			name = name[:eqIdx]
			hasEq = true
		}

		flagsPart = append(flagsPart, arg)
		if hasEq || name == "h" || name == "help" {
			continue
		}

		f := fs.Lookup(name)
		if f == nil {
			// 未识别选项留给 fs.Parse 统一报错。
			continue
		}
		if bf, ok := f.Value.(boolFlag); ok && bf.IsBoolFlag() {
			continue
		}
		if i+1 < len(args) {
			i++
			flagsPart = append(flagsPart, args[i])
		}
	}
	return flagsPart, posPart
}

// parseResolveArg 解析 --resolve 参数，支持 host=ip1,ip2 与 curl 风格的 host:port:ip。
func parseResolveArg(raw string) (string, []string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil, errors.New("resolve 参数不能为空")
	}

	var host, ipsStr string
	if eq := strings.IndexByte(raw, '='); eq > 0 {
		host = strings.TrimSpace(raw[:eq])
		ipsStr = strings.TrimSpace(raw[eq+1:])
	} else {
		parts := strings.Split(raw, ":")
		switch len(parts) {
		case 3:
			// host:port:ip 格式，兼容 curl 习惯。
			host = strings.TrimSpace(parts[0])
			ipsStr = strings.TrimSpace(parts[2])
		case 2:
			host = strings.TrimSpace(parts[0])
			ipsStr = strings.TrimSpace(parts[1])
		default:
			return "", nil, fmt.Errorf("无效 resolve 格式 %q，需为 host=ip1,ip2 或 host:port:ip", raw)
		}
	}

	if host == "" || ipsStr == "" {
		return "", nil, fmt.Errorf("无效 resolve 格式 %q", raw)
	}
	// 如果传入 URL 形式的主机名，尝试提取 Hostname。
	if strings.Contains(host, "://") {
		if u, err := url.Parse(host); err == nil && u.Hostname() != "" {
			host = u.Hostname()
		}
	}

	var ips []string
	for _, token := range strings.Split(ipsStr, ",") {
		ip := strings.TrimSpace(token)
		if ip == "" {
			continue
		}
		if net.ParseIP(ip) == nil {
			return "", nil, fmt.Errorf("resolve 中包含无效 IP: %q", ip)
		}
		ips = append(ips, ip)
	}
	if len(ips) == 0 {
		return "", nil, fmt.Errorf("resolve %q 未包含有效 IP", raw)
	}
	return host, ips, nil
}

// parseByteSize 解析带 K/M/G 或 KiB/MiB/GiB 后缀的字节数（可附带 /s）。
func parseByteSize(raw string) (int64, error) {
	s := strings.TrimSpace(strings.ToUpper(raw))
	s = strings.TrimSuffix(s, "/S")
	s = strings.TrimSuffix(s, "B")
	s = strings.TrimSuffix(s, "I")
	if s == "" || s == "0" {
		return 0, nil
	}

	multiplier := float64(1)
	switch {
	case strings.HasSuffix(s, "K"):
		multiplier = 1024
		s = strings.TrimSuffix(s, "K")
	case strings.HasSuffix(s, "M"):
		multiplier = 1024 * 1024
		s = strings.TrimSuffix(s, "M")
	case strings.HasSuffix(s, "G"):
		multiplier = 1024 * 1024 * 1024
		s = strings.TrimSuffix(s, "G")
	}

	val, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || val < 0 {
		return 0, fmt.Errorf("无法解析字节数 %q", raw)
	}
	return int64(val * multiplier), nil
}

// eventPrinter 负责把引擎事件渲染为 NDJSON 行流、彩色终端仪表盘或简洁单行日志。
type eventPrinter struct {
	mu           sync.Mutex
	stdout       io.Writer
	stderr       io.Writer
	jsonMode     bool
	isTTY        bool
	outPath      string
	enc          *json.Encoder
	hasLiveLine  bool
	sawTerminal  bool
	lastProgress time.Time
	tui          *tuiState
}

func newEventPrinter(stdout, stderr io.Writer, cfg printerConfig) *eventPrinter {
	isTTY := isTerminalWriter(stdout)
	p := &eventPrinter{
		stdout:   stdout,
		stderr:   stderr,
		jsonMode: cfg.jsonMode,
		isTTY:    isTTY,
		outPath:  cfg.outPath,
		tui:      newTUIState(stdout, cfg, isTTY),
	}
	if cfg.jsonMode {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		p.enc = enc
	}
	return p
}

// Close 在命令退出前确保终端光标恢复显示。
func (p *eventPrinter) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tui != nil {
		p.tui.restoreCursorLocked(p.stdout)
	}
}

func isTerminalWriter(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return (info.Mode() & os.ModeCharDevice) != 0
}

func (p *eventPrinter) Handle(ev dynaget.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if ev.Event == "paused" || ev.Event == "completed" || ev.Event == "failed" {
		p.sawTerminal = true
	}

	if p.jsonMode {
		_ = p.enc.Encode(ev)
		return
	}

	p.renderHuman(ev)
}

func (p *eventPrinter) EmitError(rawURL string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.sawTerminal = true
	if p.jsonMode {
		_ = p.enc.Encode(dynaget.Event{
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			Event:     "failed",
			URL:       rawURL,
			Error:     err.Error(),
		})
		return
	}
	p.clearLiveLocked()
	if p.tui != nil {
		p.tui.restoreCursorLocked(p.stdout)
	}
	fmt.Fprintf(p.stderr, "%s %v\n", p.formatTag("FAILED"), err)
}

func (p *eventPrinter) EnsureCanceled(rawURL, outPath string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sawTerminal {
		return
	}
	p.sawTerminal = true
	if outPath == "" {
		outPath = p.outPath
	}
	ev := dynaget.Event{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Event:     "paused",
		URL:       rawURL,
		Path:      outPath,
		Reason:    "signal_interrupt",
	}
	if p.jsonMode {
		_ = p.enc.Encode(ev)
		return
	}
	p.renderHuman(ev)
}

func (p *eventPrinter) EnsureFailed(rawURL string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sawTerminal {
		return
	}
	p.sawTerminal = true
	ev := dynaget.Event{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Event:     "failed",
		URL:       rawURL,
		Error:     err.Error(),
	}
	if p.jsonMode {
		_ = p.enc.Encode(ev)
		return
	}
	p.renderHuman(ev)
}

func (p *eventPrinter) EnsureCompleted(res *dynaget.Result) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sawTerminal || res == nil {
		return
	}
	p.sawTerminal = true
	ev := dynaget.Event{
		Timestamp:       time.Now().UTC().Format(time.RFC3339),
		Event:           "completed",
		URL:             res.ActiveSourceURL,
		Path:            res.OutputPath,
		DownloadedBytes: res.DownloadedBytes,
		TotalBytes:      res.TotalBytes,
		Percent:         100,
		SHA256:          res.SHA256,
		SelectedIP:      res.SelectedIP,
		DurationMs:      res.Duration.Milliseconds(),
	}
	if p.jsonMode {
		_ = p.enc.Encode(ev)
		return
	}
	p.renderHuman(ev)
}

func (p *eventPrinter) clearLiveLocked() {
	if p.tui != nil && p.tui.tuiMode {
		p.tui.clearDashboardLocked(p.stdout)
		return
	}
	if p.hasLiveLine && p.isTTY {
		fmt.Fprint(p.stdout, "\r\033[K")
		p.hasLiveLine = false
	}
}

func (p *eventPrinter) formatTag(name string) string {
	raw := "[" + name + "]"
	if p.tui == nil || !p.tui.pal.enabled {
		return raw
	}
	pal := p.tui.pal
	padded := fmt.Sprintf("%-9s", raw)
	switch name {
	case "PROBE":
		return pal.style(colProbeFG, 33, true, padded)
	case "PREFER", "REFRESH":
		return pal.style(colPreferFG, 135, true, padded)
	case "STEAL", "MIRROR":
		return pal.style(colStealFG, 172, true, padded)
	case "DECAY", "PAUSED", "FAILED":
		return pal.style(colWarnFG, 160, true, padded)
	case "DONE", "RECOVER":
		return pal.style(colDoneFG, 34, true, padded)
	default:
		return raw
	}
}

func (p *eventPrinter) renderHuman(ev dynaget.Event) {
	t := p.tui
	isTUI := t != nil && t.tuiMode

	switch ev.Event {
	case "probe":
		if t != nil {
			t.totalBytes = ev.TotalBytes
			t.server = ev.Server
			t.etag = ev.ETag
			t.proxy = ev.Proxy
			if ev.URL != "" {
				if u, err := url.Parse(ev.URL); err == nil && u.Hostname() != "" {
					t.host = u.Hostname()
				}
			}
			t.status = "DOWNLOADING"
		}
		p.clearLiveLocked()
		sizeStr := "unknown"
		if ev.TotalBytes > 0 {
			sizeStr = formatBytes(ev.TotalBytes)
		}
		proxySuffix := ""
		if ev.Proxy != "" {
			proxySuffix = " | Proxy: " + ev.Proxy
		}
		fmt.Fprintf(p.stdout, "%s HTTP %d | Size: %s | Range: %v | Server: %s | ETag: %s%s\n",
			p.formatTag("PROBE"), ev.Status, sizeStr, ev.AcceptRanges, emptyDash(ev.Server), emptyDash(ev.ETag), proxySuffix)
		if isTUI && !t.finalized {
			t.ensureCursorHiddenLocked(p.stdout)
			t.renderDashboardLocked(p.stdout)
		}

	case "prefer_ip":
		if t != nil {
			if ev.Host != "" {
				t.host = ev.Host
			}
			if ev.SelectedIP != "" {
				t.selectedIP = ev.SelectedIP
			}
		}
		p.clearLiveLocked()
		speedExtra := ""
		if ev.ProbeSpeedBps > 0 {
			speedExtra = fmt.Sprintf(", speed=%s/s", formatBytes(ev.ProbeSpeedBps))
		}
		fmt.Fprintf(p.stdout, "%s %s -> %s (%s%s, cached=%v)\n",
			p.formatTag("PREFER"), emptyDash(ev.Host), emptyDash(ev.SelectedIP), emptyDash(ev.Reason), speedExtra, ev.Cached)
		if isTUI && !t.finalized {
			t.renderDashboardLocked(p.stdout)
		}

	case "segment_steal":
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s worker #%d -> split #%d [%s..%s)\n",
			p.formatTag("STEAL"), ev.ToWorker, ev.FromWorker, formatBytes(ev.NewStart), formatBytes(ev.NewEnd))
		if isTUI && !t.finalized {
			t.renderDashboardLocked(p.stdout)
		}

	case "mirror_switch":
		if t != nil && ev.URL != "" {
			if u, err := url.Parse(ev.URL); err == nil && u.Hostname() != "" {
				t.host = u.Hostname()
				t.selectedIP = ""
			}
		}
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s -> %s (%s)\n", p.formatTag("MIRROR"), ev.URL, emptyDash(ev.Reason))
		if isTUI && !t.finalized {
			t.renderDashboardLocked(p.stdout)
		}

	case "url_refreshed":
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s source URL refreshed\n", p.formatTag("REFRESH"))
		if isTUI && !t.finalized {
			t.renderDashboardLocked(p.stdout)
		}

	case "rate_decay":
		if t != nil && ev.MaxConnections > 0 {
			t.maxConns = ev.MaxConnections
		}
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s max_conns -> %d (%s)\n", p.formatTag("DECAY"), ev.MaxConnections, emptyDash(ev.Reason))
		if isTUI && !t.finalized {
			t.renderDashboardLocked(p.stdout)
		}

	case "rate_recover":
		if t != nil && ev.MaxConnections > 0 {
			t.maxConns = ev.MaxConnections
		}
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s max_conns -> %d (%s)\n", p.formatTag("RECOVER"), ev.MaxConnections, emptyDash(ev.Reason))
		if isTUI && !t.finalized {
			t.renderDashboardLocked(p.stdout)
		}

	case "progress":
		now := time.Now()
		if t != nil {
			t.lastProgress = ev
			t.hasProgress = true
			if ev.TotalBytes > 0 {
				t.totalBytes = ev.TotalBytes
			}
			if ev.MaxConnections > 0 {
				t.maxConns = ev.MaxConnections
			}
			if ev.SelectedIP != "" {
				t.selectedIP = ev.SelectedIP
			}
			if !t.finalized {
				t.status = "DOWNLOADING"
			}
		}
		if isTUI {
			// 限制帧间隔，避免事件突发时高频重绘闪烁。
			if t.dashLines > 0 && now.Sub(t.lastRenderTime) < 80*time.Millisecond {
				return
			}
			t.ensureCursorHiddenLocked(p.stdout)
			t.renderDashboardLocked(p.stdout)
			return
		}
		// 简洁模式/非交互终端输出单行进度；非交互管道节流为每秒一行。
		if !p.isTTY && !p.lastProgress.IsZero() && now.Sub(p.lastProgress) < time.Second {
			return
		}
		p.lastProgress = now
		line := formatProgressLine(ev)
		if p.isTTY {
			fmt.Fprintf(p.stdout, "\r\033[K%s", line)
			p.hasLiveLine = true
		} else {
			fmt.Fprintln(p.stdout, line)
		}

	case "paused":
		outPath := ev.Path
		if outPath == "" {
			outPath = p.outPath
		}
		if t != nil {
			t.status = "PAUSED"
			if outPath == "" {
				outPath = t.filename
			}
			if ev.DownloadedBytes > 0 {
				t.lastProgress.DownloadedBytes = ev.DownloadedBytes
			}
			if ev.TotalBytes > 0 {
				t.totalBytes = ev.TotalBytes
				t.lastProgress.TotalBytes = ev.TotalBytes
			}
			if ev.Percent > 0 {
				t.lastProgress.Percent = ev.Percent
			}
		}
		dlBytes := ev.DownloadedBytes
		totBytes := ev.TotalBytes
		if t != nil && dlBytes == 0 {
			dlBytes = t.lastProgress.DownloadedBytes
		}
		if t != nil && totBytes == 0 {
			totBytes = t.totalBytes
		}

		if isTUI {
			t.renderDashboardLocked(p.stdout)
			t.dashLines = 0
			t.finalized = true
			t.restoreCursorLocked(p.stdout)
			fmt.Fprintf(p.stdout, "\n%s %s (%s / %s, resume saved to .part)\n",
				p.formatTag("PAUSED"), emptyDash(outPath), formatBytes(dlBytes), formatTotal(totBytes))
			return
		}
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s %s (%s / %s, resume saved to .part)\n",
			p.formatTag("PAUSED"), emptyDash(outPath), formatBytes(dlBytes), formatTotal(totBytes))

	case "completed":
		outPath := ev.Path
		if outPath == "" {
			outPath = p.outPath
		}
		if t != nil {
			t.status = "COMPLETED"
			if ev.Path != "" {
				t.filename = filepath.Base(ev.Path)
			}
			if ev.TotalBytes > 0 {
				t.totalBytes = ev.TotalBytes
			}
			if ev.SelectedIP != "" {
				t.selectedIP = ev.SelectedIP
			}
		}
		if isTUI {
			t.renderDashboardLocked(p.stdout)
			t.dashLines = 0
			t.finalized = true
			t.restoreCursorLocked(p.stdout)
			fmt.Fprintf(p.stdout, "\n%s %s | %s | avg %s/s | sha256=%s | %.2fs\n",
				p.formatTag("DONE"),
				emptyDash(outPath),
				formatBytes(ev.TotalBytes),
				formatAvgSpeed(ev.TotalBytes, ev.DurationMs),
				shortHash(ev.SHA256),
				float64(ev.DurationMs)/1000.0)
			return
		}
		p.clearLiveLocked()
		fmt.Fprintf(p.stdout, "%s %s | %s | avg %s/s | sha256=%s | %.2fs\n",
			p.formatTag("DONE"),
			emptyDash(outPath),
			formatBytes(ev.TotalBytes),
			formatAvgSpeed(ev.TotalBytes, ev.DurationMs),
			shortHash(ev.SHA256),
			float64(ev.DurationMs)/1000.0)

	case "failed":
		if t != nil {
			t.status = "FAILED"
		}
		if isTUI {
			if t.hasProgress || t.totalBytes > 0 {
				t.renderDashboardLocked(p.stdout)
				t.dashLines = 0
				fmt.Fprintln(p.stdout)
			} else {
				t.clearDashboardLocked(p.stdout)
			}
			t.finalized = true
			t.restoreCursorLocked(p.stdout)
		} else {
			p.clearLiveLocked()
		}
		fmt.Fprintf(p.stderr, "%s %s\n", p.formatTag("FAILED"), emptyDash(ev.Error))
	}
}

func formatProgressLine(ev dynaget.Event) string {
	bar := renderBlockBar(ev.TotalBytes, ev.DownloadedBytes, ev.Segments, 24)
	eta := formatETASeconds(ev.ETASec)
	if ev.ETASec == 0 && ev.SpeedBps > 0 && ev.TotalBytes > ev.DownloadedBytes {
		eta = "<1s"
	}
	return fmt.Sprintf("[%s] %5.1f%% | %s / %s | %s/s | conns %d/%d | ETA %s",
		bar,
		ev.Percent,
		formatBytes(ev.DownloadedBytes),
		formatTotal(ev.TotalBytes),
		formatBytes(ev.SpeedBps),
		ev.ActiveConnections,
		ev.MaxConnections,
		eta,
	)
}

// formatETASeconds 将剩余秒数格式化为可读的紧凑时长（秒 / 分秒 / 时分 / 天时）。
func formatETASeconds(sec int64) string {
	if sec <= 0 {
		return "--"
	}
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	if sec < 3600 {
		m := sec / 60
		s := sec % 60
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm%ds", m, s)
	}
	if sec < 86400 {
		h := sec / 3600
		m := (sec % 3600) / 60
		if m == 0 {
			return fmt.Sprintf("%dh", h)
		}
		return fmt.Sprintf("%dh%dm", h, m)
	}
	d := sec / 86400
	h := (sec % 86400) / 3600
	if h == 0 {
		return fmt.Sprintf("%dd", d)
	}
	return fmt.Sprintf("%dd%dh", d, h)
}

// renderBlockBar 根据分段区间或总进度生成轻量字符进度条。
func renderBlockBar(totalBytes, downloaded int64, segments []dynaget.SegmentSnapshot, width int) string {
	if width <= 0 {
		return ""
	}
	if totalBytes <= 0 {
		return strings.Repeat("=", width/2) + strings.Repeat(".", width-width/2)
	}

	if len(segments) == 0 {
		filled := int((downloaded * int64(width)) / totalBytes)
		if filled > width {
			filled = width
		}
		if filled < 0 {
			filled = 0
		}
		return strings.Repeat("#", filled) + strings.Repeat(".", width-filled)
	}

	buf := make([]byte, width)
	for i := 0; i < width; i++ {
		bStart := (int64(i) * totalBytes) / int64(width)
		bEnd := (int64(i+1) * totalBytes) / int64(width)
		if bEnd <= bStart {
			bEnd = bStart + 1
		}

		ch := byte('.')
		allDone := true
		hasSlice := false
		hasPartial := false

		for _, seg := range segments {
			if seg.End <= bStart || seg.Start >= bEnd {
				continue
			}
			hasSlice = true
			overlapStart := max64(seg.Start, bStart)
			overlapEnd := min64(seg.End, bEnd)
			if seg.Current < overlapEnd {
				allDone = false
			}
			if seg.Current > overlapStart {
				hasPartial = true
			}
		}

		if hasSlice && allDone {
			ch = '#'
		} else if hasPartial {
			ch = '='
		}
		buf[i] = ch
	}
	return string(buf)
}

func formatTotal(n int64) string {
	if n <= 0 {
		return "?"
	}
	return formatBytes(n)
}

func formatBytes(b int64) string {
	const (
		kiB = 1024
		miB = 1024 * kiB
		giB = 1024 * miB
	)
	switch {
	case b >= giB:
		return fmt.Sprintf("%.2f GiB", float64(b)/float64(giB))
	case b >= miB:
		return fmt.Sprintf("%.1f MiB", float64(b)/float64(miB))
	case b >= kiB:
		return fmt.Sprintf("%.1f KiB", float64(b)/float64(kiB))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatAvgSpeed(totalBytes, durationMs int64) string {
	if durationMs <= 0 || totalBytes <= 0 {
		return "0 B"
	}
	bps := (totalBytes * 1000) / durationMs
	return formatBytes(bps)
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return emptyDash(h)
}

func emptyDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
