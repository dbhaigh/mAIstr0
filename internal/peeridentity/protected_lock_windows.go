//go:build windows

package peeridentity

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

func acquireProtectedIdentityLock(path string) (func() error, error) {
	file, err := os.OpenFile(path+".protected.lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("peeridentity: open protected identity lock: %w", err)
	}
	var overlapped windows.Overlapped
	err = windows.LockFileEx(windows.Handle(file.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("peeridentity: acquire protected identity lock: %w", err), file.Close())
	}
	return func() error {
		return errors.Join(windows.UnlockFileEx(windows.Handle(file.Fd()), 0, 1, 0, &overlapped), file.Close())
	}, nil
}
