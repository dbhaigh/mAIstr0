package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
)

// EnsureMappingDirectory prepares a service backend's session directory.
// The caller supplies its configuration and storage error identities.
func EnsureMappingDirectory(path string, invalidConfig, unavailable error) (string, error) {
	if path == "" || !filepath.IsAbs(path) || strings.ContainsRune(path, '\x00') {
		return "", invalidConfig
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return "", unavailable
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", unavailable
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", unavailable
	}
	return filepath.Clean(resolved), nil
}

// MappingFilename keeps opaque session IDs out of filesystem paths.
func MappingFilename(sessionID string) string {
	digest := sha256.Sum256([]byte(sessionID))
	return hex.EncodeToString(digest[:]) + ".json"
}
