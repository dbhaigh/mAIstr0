//go:build linux || freebsd || openbsd || netbsd || dragonfly

package execution

import "syscall"

func signalProcessGroup(pgid int, signal syscall.Signal) error {
	return syscall.Kill(-pgid, signal)
}
