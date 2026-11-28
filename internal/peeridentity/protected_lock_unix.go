//go:build linux || darwin

package peeridentity

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func acquireProtectedIdentityLock(path string) (func() error, error) {
	file, err := os.OpenFile(path+".protected.lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("peeridentity: open protected identity lock: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("peeridentity: acquire protected identity lock: %w", err), file.Close())
	}
	return func() error {
		return errors.Join(syscall.Flock(int(file.Fd()), syscall.LOCK_UN), file.Close())
	}, nil
}
