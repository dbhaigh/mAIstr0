//go:build windows

package peeridentity

func syncPrivateDirectory(string) error {
	// Windows has no portable directory-handle fsync equivalent. The temp file
	// is flushed before the atomic replace operation.
	return nil
}
