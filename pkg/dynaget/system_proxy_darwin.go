//go:build darwin

package dynaget

import (
	"context"
	"os/exec"
	"time"
)

// readPlatformSystemProxy 在 macOS 下通过 scutil --proxy 读取系统代理设置。
func readPlatformSystemProxy() *sysProxyConfig {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	out, err := exec.CommandContext(ctx, "scutil", "--proxy").Output()
	if err != nil || len(out) == 0 {
		return nil
	}
	return parseScutilProxyOutput(string(out))
}
