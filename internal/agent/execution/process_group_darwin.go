package execution

import (
	"errors"
	"fmt"
	"syscall"

	"golang.org/x/sys/unix"
)

// Process states and flags from Darwin's sys/proc.h.
const (
	darwinZombieState = 5      // SZOMB
	darwinExitingFlag = 0x2000 // P_WEXIT
)

func signalProcessGroup(pgid int, signal syscall.Signal) error {
	err := syscall.Kill(-pgid, signal)
	if !errors.Is(err, syscall.EPERM) {
		return err
	}

	// Darwin can report EPERM when the only members are exiting or zombies.
	// Keep permission errors when any member has not started exiting.
	members, inspectErr := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if inspectErr != nil {
		return errors.Join(err, fmt.Errorf("inspect process group: %w", inspectErr))
	}
	exiting := false
	for _, member := range members {
		if member.Proc.P_stat == darwinZombieState {
			continue
		}
		if member.Proc.P_flag&darwinExitingFlag == 0 {
			return err
		}
		exiting = true
	}
	if exiting {
		// They do not need another signal, but Close still needs to wait.
		return nil
	}
	return syscall.ESRCH
}
