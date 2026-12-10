//go:build darwin || freebsd || openbsd || netbsd

package main

import (
	"os"
	"syscall"
	"unsafe"
)

const ioctlTIOCGWINSZ = 0x40087468

type termWinsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

// getTerminalSize 获取终端当前列数与行数，失败时返回保守默认值。
func getTerminalSize(w interface{}) (cols, rows int) {
	f, ok := w.(*os.File)
	if !ok {
		return 100, 30
	}
	var ws termWinsize
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), uintptr(ioctlTIOCGWINSZ), uintptr(unsafe.Pointer(&ws)))
	if errno != 0 || ws.Col == 0 || ws.Row == 0 {
		return envTermSize(100, 30)
	}
	return int(ws.Col), int(ws.Row)
}
