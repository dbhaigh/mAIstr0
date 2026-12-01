//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package execution

import (
	"errors"
	"os/exec"
)

var errProcessTreeUnsupported = errors.New("process-tree termination is unavailable")

func processTreeSupported() bool { return false }

func startProcessTree(*exec.Cmd) (processTree, error) {
	return nil, errProcessTreeUnsupported
}
