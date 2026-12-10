//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd

package main

// getTerminalSize 在非 Unix 平台通过环境变量或默认值返回终端尺寸。
func getTerminalSize(_ interface{}) (cols, rows int) {
	return envTermSize(100, 30)
}
