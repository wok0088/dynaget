package dynaget

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// DefaultCloudflareCIDRs 来自 Cloudflare 公开公布的全球 IPv4 边缘网段（25 条）。
var DefaultCloudflareCIDRs = []string{
	"173.245.48.0/20",
	"103.21.244.0/22",
	"103.22.200.0/22",
	"103.31.4.0/22",
	"141.101.64.0/18",
	"108.162.192.0/18",
	"190.93.240.0/20",
	"188.114.96.0/20",
	"197.234.240.0/22",
	"198.41.128.0/17",
	"162.158.0.0/15",
	"104.16.0.0/12",
	"172.64.0.0/17",
	"172.64.128.0/18",
	"172.64.192.0/19",
	"172.64.224.0/22",
	"172.64.229.0/24",
	"172.64.230.0/23",
	"172.64.232.0/21",
	"172.64.240.0/21",
	"172.64.248.0/21",
	"172.65.0.0/16",
	"172.66.0.0/16",
	"172.67.0.0/16",
	"131.0.72.0/22",
}

const preferCacheTTL = 24 * time.Hour

// NetworkRouter 封装自定义域名解析拨号、HTTP/1.1 并发策略、代理检测与节点择优缓存。
type NetworkRouter struct {
	opts             *Options
	proxyFunc        func(*http.Request) (*url.URL, error)
	usesProxy        bool
	detectedProxyURL string
	cachePath        string
	client           *http.Client
	transport        *http.Transport
	baseDialer       *net.Dialer
	mu               sync.RWMutex
	hostIPs          map[string][]string
	hostIPIndex      map[string]int
	badIPCounts      map[string]int
	cachedMarked     map[string]bool
}

// NewNetworkRouter 根据 Options 构建网络路由器与 HTTP 客户端。
func NewNetworkRouter(opts *Options) (*NetworkRouter, error) {
	if opts == nil {
		return nil, fmt.Errorf("%w：opts 不能为空", ErrInvalidConfig)
	}
	connectTimeout := opts.ConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = DefaultConnectTimeout
	}
	maxConns := opts.MaxConnections
	if maxConns <= 0 {
		maxConns = DefaultMaxConnections
	}
	forceHTTP1 := opts.ForceHTTP1 == nil || *opts.ForceHTTP1

	nr := &NetworkRouter{
		opts:         opts,
		baseDialer:   &net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second},
		hostIPs:      make(map[string][]string),
		hostIPIndex:  make(map[string]int),
		badIPCounts:  make(map[string]int),
		cachedMarked: make(map[string]bool),
	}

	if opts.ProxyURL != "" {
		parsed, err := url.Parse(opts.ProxyURL)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return nil, fmt.Errorf("%w：代理地址格式无效 %q", ErrInvalidConfig, opts.ProxyURL)
		}
		nr.proxyFunc = http.ProxyURL(parsed)
		nr.usesProxy = true
		nr.detectedProxyURL = redactProxyURL(parsed)
	} else if hasEnvProxyVar() {
		nr.proxyFunc = http.ProxyFromEnvironment
	} else {
		sysProxy := readPlatformSystemProxy()
		if sysProxy.enabled() {
			nr.proxyFunc = sysProxy.ProxyForURL
		} else {
			nr.proxyFunc = http.ProxyFromEnvironment
		}
	}

	// 检查主地址与备用地址是否命中环境变量代理或系统代理。
	if !nr.usesProxy {
		for _, raw := range append([]string{opts.URL}, opts.MirrorURLs...) {
			if req, err := http.NewRequest(http.MethodGet, raw, nil); err == nil {
				if p, err := nr.proxyFunc(req); err == nil && p != nil {
					nr.usesProxy = true
					nr.detectedProxyURL = redactProxyURL(p)
					break
				}
			}
		}
	}

	nr.cachePath = resolvePreferCachePath(opts.PreferCacheDir)

	if !nr.usesProxy {
		for host, ips := range opts.ResolveMap {
			cleaned := dedupeIPs(ips)
			if len(cleaned) > 0 {
				nr.hostIPs[strings.ToLower(host)] = cleaned
			}
		}
		// 若开启自动 CF 优选且调用方未手写指定 IP，则先尝试加载本机有效缓存。
		if opts.AutoPreferCF {
			nr.loadPreferCache()
		}
	}

	if opts.TestTransport != nil {
		nr.client = &http.Client{Transport: opts.TestTransport}
		return nr, nil
	}

	tr := &http.Transport{
		Proxy:                 nr.proxyFunc,
		MaxIdleConns:          max(64, maxConns*4),
		MaxIdleConnsPerHost:   max(32, maxConns*2),
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   connectTimeout,
		ResponseHeaderTimeout: connectTimeout * 2,
		DisableCompression:    true,
	}
	if opts.TLSClientConfig != nil {
		tr.TLSClientConfig = opts.TLSClientConfig.Clone()
	}
	if forceHTTP1 && !nr.usesProxy {
		// 禁止协商 ALPN h2，确保直连并发拉起独立的 HTTP/1.1 TCP 连接。
		tr.TLSNextProto = make(map[string]func(string, *tls.Conn) http.RoundTripper)
	}
	if !nr.usesProxy {
		tr.DialContext = nr.dialContext
	} else {
		tr.DialContext = nr.baseDialer.DialContext
	}
	nr.transport = tr
	nr.client = &http.Client{Transport: tr}
	return nr, nil
}

// Client 返回配置好连接池与拨号策略的 HTTP 客户端。
func (n *NetworkRouter) Client() *http.Client {
	return n.client
}

// UsesProxy 返回当前是否处于代理模式。
func (n *NetworkRouter) UsesProxy() bool {
	return n.usesProxy
}

// ProxyDisplay 返回用于展示的脱敏代理地址（若直连则为空字符串）。
func (n *NetworkRouter) ProxyDisplay(rawURL string) string {
	if n.proxyFunc != nil && rawURL != "" {
		if req, err := http.NewRequest(http.MethodGet, rawURL, nil); err == nil {
			if p, err := n.proxyFunc(req); err == nil && p != nil {
				return redactProxyURL(p)
			}
		}
	}
	if n.usesProxy {
		return n.detectedProxyURL
	}
	return ""
}

// CloseIdleConnections 释放空闲网络连接到连接池，用于切换优选节点后重连。
func (n *NetworkRouter) CloseIdleConnections() {
	if n.transport != nil {
		n.transport.CloseIdleConnections()
	}
}

// CurrentIP 返回指定域名当前正在优先使用的节点 IP。
func (n *NetworkRouter) CurrentIP(host string) (ip string, fromCache bool) {
	key := strings.ToLower(host)
	n.mu.RLock()
	defer n.mu.RUnlock()
	ips := n.hostIPs[key]
	if len(ips) == 0 {
		return "", false
	}
	idx := n.hostIPIndex[key] % len(ips)
	return ips[idx], n.cachedMarked[key]
}

// WarmupHost 针对未手动绑定候选 IP 的多记录域名，通过系统 DNS 探测排序最快 IP。
func (n *NetworkRouter) WarmupHost(ctx context.Context, rawURL string) {
	if n.usesProxy || n.opts.TestTransport != nil {
		return
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}
	host := u.Hostname()
	port := portForURL(u)
	key := strings.ToLower(host)

	n.mu.RLock()
	existing := append([]string(nil), n.hostIPs[key]...)
	n.mu.RUnlock()

	if len(existing) == 0 {
		if net.ParseIP(host) != nil {
			return
		}
		lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		addrs, err := net.DefaultResolver.LookupIPAddr(lookupCtx, host)
		cancel()
		if err != nil || len(addrs) <= 1 {
			return
		}
		for _, a := range addrs {
			existing = append(existing, a.IP.String())
		}
		existing = dedupeIPs(existing)
	}
	if len(existing) <= 1 {
		return
	}

	ranked := n.rankIPsByHandshake(ctx, host, port, existing, u.Scheme == "https")
	if len(ranked) > 0 {
		n.mu.Lock()
		n.hostIPs[key] = ranked
		n.hostIPIndex[key] = 0
		n.mu.Unlock()
	}
}

// ReportFailure 记录当前 IP 连接故障，连续异常达到阈值时自动切换至下一候选 IP。
func (n *NetworkRouter) ReportFailure(host, failedIP string) (switched bool, newIP string) {
	if failedIP == "" || n.usesProxy {
		return false, ""
	}
	key := strings.ToLower(host)
	n.mu.Lock()
	defer n.mu.Unlock()
	ips := n.hostIPs[key]
	if len(ips) <= 1 {
		return false, ""
	}
	badKey := key + "|" + failedIP
	n.badIPCounts[badKey]++
	if n.badIPCounts[badKey] < 2 {
		return false, ""
	}
	curIdx := n.hostIPIndex[key] % len(ips)
	if ips[curIdx] != failedIP {
		return false, ""
	}
	nextIdx := (curIdx + 1) % len(ips)
	n.hostIPIndex[key] = nextIdx
	n.badIPCounts[badKey] = 0
	return true, ips[nextIdx]
}

// ProbeAndApplyCF 执行 Cloudflare 轻量 CIDR 抽样探针，验证通过后更新优选 IP 池并写入本地缓存。
func (n *NetworkRouter) ProbeAndApplyCF(ctx context.Context, rawURL string, headers map[string]string) (bestIP string, speedBps int64, ok bool) {
	if n.usesProxy {
		return "", 0, false
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", 0, false
	}
	host := u.Hostname()
	port := portForURL(u)

	cidrs := n.opts.ProbeCIDRs
	if len(cidrs) == 0 {
		cidrs = DefaultCloudflareCIDRs
	}
	samples := sampleIPsFromCIDRs(cidrs, n.opts.ProbeSampleCount)
	if len(samples) == 0 {
		return "", 0, false
	}

	// 第一阶段：并发握手测延迟，取前 ProbeTopCount 名
	ranked := n.rankIPsByHandshake(ctx, host, port, samples, u.Scheme == "https")
	if len(ranked) == 0 {
		return "", 0, false
	}
	if len(ranked) > n.opts.ProbeTopCount {
		ranked = ranked[:n.opts.ProbeTopCount]
	}

	// 第二阶段：使用目标 URL 直接发小 Range 探测实际可用性与吞吐
	type speedCandidate struct {
		ip  string
		bps int64
	}
	var passed []speedCandidate
	for _, ip := range ranked {
		if ctx.Err() != nil {
			break
		}
		bps, err := n.measureRangeThroughput(ctx, rawURL, host, port, ip, headers)
		if err == nil && bps > 0 {
			passed = append(passed, speedCandidate{ip: ip, bps: bps})
		}
	}
	if len(passed) == 0 {
		return "", 0, false
	}

	sort.Slice(passed, func(i, j int) bool { return passed[i].bps > passed[j].bps })
	ordered := make([]string, 0, len(passed))
	for _, c := range passed {
		ordered = append(ordered, c.ip)
	}

	key := strings.ToLower(host)
	n.mu.Lock()
	n.hostIPs[key] = ordered
	n.hostIPIndex[key] = 0
	n.cachedMarked[key] = false
	n.mu.Unlock()
	n.CloseIdleConnections()

	n.savePreferEntry(NodeCacheEntry{
		Host:           key,
		PreferredIPs:   ordered,
		LastSpeedBps:   passed[0].bps,
		VerifiedAtUnix: time.Now().Unix(),
	})
	return ordered[0], passed[0].bps, true
}

func (n *NetworkRouter) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return n.baseDialer.DialContext(ctx, network, address)
	}
	key := strings.ToLower(host)

	n.mu.RLock()
	ips := append([]string(nil), n.hostIPs[key]...)
	idx := n.hostIPIndex[key]
	n.mu.RUnlock()

	if len(ips) == 0 {
		return n.baseDialer.DialContext(ctx, network, address)
	}

	var lastErr error
	for i := 0; i < len(ips); i++ {
		targetIP := ips[(idx+i)%len(ips)]
		conn, err := n.baseDialer.DialContext(ctx, network, net.JoinHostPort(targetIP, port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return n.baseDialer.DialContext(ctx, network, address)
}

func (n *NetworkRouter) rankIPsByHandshake(ctx context.Context, host, port string, ips []string, useTLS bool) []string {
	type item struct {
		ip  string
		rtt time.Duration
	}
	probeCtx, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	defer cancel()

	ch := make(chan item, len(ips))
	sem := make(chan struct{}, 24)
	var wg sync.WaitGroup
	for _, ip := range ips {
		wg.Add(1)
		go func(candidate string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-probeCtx.Done():
				return
			}
			start := time.Now()
			dialer := &net.Dialer{Timeout: 1200 * time.Millisecond}
			conn, err := dialer.DialContext(probeCtx, "tcp", net.JoinHostPort(candidate, port))
			if err != nil {
				return
			}
			if useTLS {
				tlsCfg := &tls.Config{ServerName: host}
				if n.opts.TLSClientConfig != nil {
					tlsCfg = n.opts.TLSClientConfig.Clone()
					tlsCfg.ServerName = host
				}
				tconn := tls.Client(conn, tlsCfg)
				_ = tconn.SetDeadline(time.Now().Add(1200 * time.Millisecond))
				if err := tconn.HandshakeContext(probeCtx); err != nil {
					_ = tconn.Close()
					return
				}
				_ = tconn.Close()
			} else {
				_ = conn.Close()
			}
			ch <- item{ip: candidate, rtt: time.Since(start)}
		}(ip)
	}
	wg.Wait()
	close(ch)

	var okList []item
	for it := range ch {
		okList = append(okList, it)
	}
	sort.Slice(okList, func(i, j int) bool { return okList[i].rtt < okList[j].rtt })
	res := make([]string, 0, len(okList))
	for _, it := range okList {
		res = append(res, it.ip)
	}
	return res
}

func (n *NetworkRouter) measureRangeThroughput(ctx context.Context, rawURL, host, port, ip string, headers map[string]string) (int64, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()

	tr := &http.Transport{
		DisableCompression: true,
		TLSClientConfig: func() *tls.Config {
			if n.opts.TLSClientConfig != nil {
				c := n.opts.TLSClientConfig.Clone()
				c.ServerName = host
				return c
			}
			return &tls.Config{ServerName: host}
		}(),
		DialContext: func(c context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 1500 * time.Millisecond}).DialContext(c, network, net.JoinHostPort(ip, port))
		},
	}
	defer tr.CloseIdleConnections()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if n.opts.UserAgent != "" && req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", n.opts.UserAgent)
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", n.opts.ProbeRangeBytes-1))

	client := &http.Client{Transport: tr}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	totalRead, err := io.Copy(io.Discard, io.LimitReader(resp.Body, n.opts.ProbeRangeBytes))
	if err != nil && !errors.Is(err, io.EOF) && totalRead == 0 {
		return 0, err
	}
	elapsed := time.Since(start).Seconds()
	if elapsed <= 0.001 {
		elapsed = 0.001
	}
	return int64(float64(totalRead) / elapsed), nil
}

func resolvePreferCachePath(dir string) string {
	if dir == "" {
		base, err := os.UserConfigDir()
		if err != nil {
			base = os.TempDir()
		}
		dir = filepath.Join(base, "dynaget")
	}
	return filepath.Join(dir, "prefer_cache.json")
}

func (n *NetworkRouter) loadPreferCache() {
	data, err := os.ReadFile(n.cachePath)
	if err != nil {
		return
	}
	var cache map[string]NodeCacheEntry
	if json.Unmarshal(data, &cache) != nil {
		return
	}
	now := time.Now()
	for host, entry := range cache {
		key := strings.ToLower(host)
		if _, exists := n.hostIPs[key]; exists {
			continue
		}
		if len(entry.PreferredIPs) == 0 || now.Sub(time.Unix(entry.VerifiedAtUnix, 0)) > preferCacheTTL {
			continue
		}
		n.hostIPs[key] = dedupeIPs(entry.PreferredIPs)
		n.cachedMarked[key] = true
	}
}

func (n *NetworkRouter) savePreferEntry(entry NodeCacheEntry) {
	if n.cachePath == "" {
		return
	}
	_ = os.MkdirAll(filepath.Dir(n.cachePath), 0o755)
	cache := make(map[string]NodeCacheEntry)
	if raw, err := os.ReadFile(n.cachePath); err == nil {
		_ = json.Unmarshal(raw, &cache)
	}
	cache[strings.ToLower(entry.Host)] = entry
	if out, err := json.MarshalIndent(cache, "", "  "); err == nil {
		_ = os.WriteFile(n.cachePath, out, 0o600)
	}
}

func portForURL(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

func dedupeIPs(ips []string) []string {
	seen := make(map[string]bool, len(ips))
	var out []string
	for _, ip := range ips {
		ip = strings.TrimSpace(ip)
		if ip == "" || seen[ip] {
			continue
		}
		if net.ParseIP(ip) == nil {
			continue
		}
		seen[ip] = true
		out = append(out, ip)
	}
	return out
}

func sampleIPsFromCIDRs(cidrs []string, count int) []string {
	if count <= 0 || len(cidrs) == 0 {
		return nil
	}
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	var parsed []*net.IPNet
	for _, raw := range cidrs {
		raw = strings.TrimSpace(raw)
		if !strings.Contains(raw, "/") {
			if ip := net.ParseIP(raw); ip != nil && ip.To4() != nil {
				parsed = append(parsed, &net.IPNet{IP: ip.To4(), Mask: net.CIDRMask(32, 32)})
			}
			continue
		}
		_, ipNet, err := net.ParseCIDR(raw)
		if err == nil && ipNet.IP.To4() != nil {
			parsed = append(parsed, ipNet)
		}
	}
	if len(parsed) == 0 {
		return nil
	}
	seen := make(map[string]bool, count)
	var out []string
	// 先每个 CIDR 至少抽 1 个保证分布均匀，再补齐总数
	for round := 0; len(out) < count && round < 10; round++ {
		for _, ipNet := range parsed {
			if len(out) >= count {
				break
			}
			ip := randomIPv4InNet(rng, ipNet)
			if ip != "" && !seen[ip] {
				seen[ip] = true
				out = append(out, ip)
			}
		}
	}
	return out
}

func randomIPv4InNet(rng *rand.Rand, ipNet *net.IPNet) string {
	ip4 := ipNet.IP.To4()
	if ip4 == nil {
		return ""
	}
	ones, bits := ipNet.Mask.Size()
	if bits != 32 {
		return ""
	}
	if ones == 32 {
		return ip4.String()
	}
	base := binary.BigEndian.Uint32(ip4)
	hostBits := uint32(32 - ones)
	size := uint32(1) << hostBits
	if size <= 2 {
		return ip4.String()
	}
	// 跳过 .0 网络地址和广播地址
	offset := 1 + uint32(rng.Intn(int(size-2)))
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, base+offset)
	return net.IP(buf).String()
}
