//go:build !windows && !linux && !darwin

package hardware

func currentSystemUsage() SystemUsage {
	return SystemUsage{}
}
