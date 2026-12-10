//go:build !darwin

package dynaget

// readPlatformSystemProxy 在非 macOS 平台返回空（依赖环境变量或显式 --proxy）。
func readPlatformSystemProxy() *sysProxyConfig {
	return nil
}
