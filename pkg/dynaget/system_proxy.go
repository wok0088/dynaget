package dynaget

import (
	"bufio"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// sysProxyConfig 保存从系统网络配置读取到的 HTTP/HTTPS/SOCKS 代理与例外规则。
type sysProxyConfig struct {
	httpProxy  *url.URL
	httpsProxy *url.URL
	socksProxy *url.URL
	exceptions []string
}

func (c *sysProxyConfig) enabled() bool {
	return c != nil && (c.httpProxy != nil || c.httpsProxy != nil || c.socksProxy != nil)
}

func (c *sysProxyConfig) ProxyForURL(req *http.Request) (*url.URL, error) {
	if c == nil || req == nil || req.URL == nil {
		return nil, nil
	}
	host := req.URL.Hostname()
	if host == "" || isLoopbackHost(host) || envNoProxyMatches(host) || c.matchesException(host) {
		return nil, nil
	}

	switch strings.ToLower(req.URL.Scheme) {
	case "https":
		if c.httpsProxy != nil {
			return c.httpsProxy, nil
		}
		if c.socksProxy != nil {
			return c.socksProxy, nil
		}
		if c.httpProxy != nil {
			return c.httpProxy, nil
		}
	case "http":
		if c.httpProxy != nil {
			return c.httpProxy, nil
		}
		if c.socksProxy != nil {
			return c.socksProxy, nil
		}
	}
	return nil, nil
}

func (c *sysProxyConfig) matchesException(host string) bool {
	for _, pat := range c.exceptions {
		if matchHostPattern(host, pat) {
			return true
		}
	}
	return false
}

// parseScutilProxyOutput 解析 macOS `scutil --proxy` 输出。
func parseScutilProxyOutput(raw string) *sysProxyConfig {
	kv := make(map[string]string)
	var exceptions []string

	inExceptions := false
	scanner := bufio.NewScanner(strings.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if inExceptions {
			if line == "}" {
				inExceptions = false
				continue
			}
			if idx := strings.Index(line, ":"); idx >= 0 {
				pat := strings.TrimSpace(line[idx+1:])
				if pat != "" {
					exceptions = append(exceptions, pat)
				}
			}
			continue
		}
		if strings.HasPrefix(line, "ExceptionsList") && strings.Contains(line, "<array>") {
			inExceptions = true
			continue
		}
		if idx := strings.Index(line, ":"); idx > 0 {
			k := strings.TrimSpace(line[:idx])
			v := strings.TrimSpace(line[idx+1:])
			kv[k] = v
		}
	}

	cfg := &sysProxyConfig{exceptions: exceptions}
	if kv["HTTPEnable"] == "1" {
		cfg.httpProxy = buildProxyURL("http", kv["HTTPProxy"], kv["HTTPPort"])
	}
	if kv["HTTPSEnable"] == "1" {
		cfg.httpsProxy = buildProxyURL("http", kv["HTTPSProxy"], kv["HTTPSPort"])
	}
	if kv["SOCKSEnable"] == "1" {
		cfg.socksProxy = buildProxyURL("socks5", kv["SOCKSProxy"], kv["SOCKSPort"])
	}
	if !cfg.enabled() {
		return nil
	}
	return cfg
}

func buildProxyURL(scheme, host, portStr string) *url.URL {
	host = strings.TrimSpace(host)
	portStr = strings.TrimSpace(portStr)
	if host == "" {
		return nil
	}
	if port, err := strconv.Atoi(portStr); err != nil || port <= 0 || port > 65535 {
		return nil
	}
	return &url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(host, portStr),
	}
}

func hasEnvProxyVar() bool {
	for _, k := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return true
		}
	}
	return false
}

func envNoProxyMatches(host string) bool {
	noProxy := strings.TrimSpace(os.Getenv("NO_PROXY"))
	if noProxy == "" {
		noProxy = strings.TrimSpace(os.Getenv("no_proxy"))
	}
	if noProxy == "" {
		return false
	}
	for _, token := range strings.Split(noProxy, ",") {
		pat := strings.TrimSpace(token)
		if pat == "" {
			continue
		}
		if pat == "*" || matchHostPattern(host, pat) {
			return true
		}
	}
	return false
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func matchHostPattern(host, pattern string) bool {
	host = strings.ToLower(strings.TrimSpace(host))
	pat := strings.ToLower(strings.TrimSpace(pattern))
	if host == "" || pat == "" {
		return false
	}
	// 去除可选端口部分（如 localhost:7890 或 .example.com:80）。
	if hOnly, _, err := net.SplitHostPort(pat); err == nil {
		pat = hOnly
	}
	if _, ipNet, err := net.ParseCIDR(pat); err == nil {
		if ip := net.ParseIP(host); ip != nil {
			return ipNet.Contains(ip)
		}
	}
	if pat == host {
		return true
	}
	// *suffix（例如 *.local、*zhihu.com）或 .domain（NO_PROXY 常用格式）。
	if strings.HasPrefix(pat, "*") {
		suf := strings.TrimPrefix(pat, "*")
		if strings.HasPrefix(suf, ".") {
			return strings.HasSuffix(host, suf) || host == strings.TrimPrefix(suf, ".")
		}
		return strings.HasSuffix(host, suf)
	}
	if strings.HasPrefix(pat, ".") {
		return strings.HasSuffix(host, pat) || host == strings.TrimPrefix(pat, ".")
	}
	// prefix*（例如 macOS ExceptionsList 中的 127.*、192.168.*、172.2*）。
	if strings.HasSuffix(pat, "*") {
		pref := strings.TrimSuffix(pat, "*")
		return strings.HasPrefix(host, pref)
	}
	return false
}

func redactProxyURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	copied := *u
	copied.User = nil
	return copied.String()
}
