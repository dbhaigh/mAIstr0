//go:build !windows && !linux && !darwin

package peeridentity

import "errors"

func acquireProtectedIdentityLock(string) (func() error, error) {
	return nil, errors.New("peeridentity: protected identity locking is unsupported on this platform")
}
