package nodeagent

import (
	"context"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/hardware"
)

const hardwareProbeInterval = 5 * time.Second
const hardwareTelemetryStaleAfter = 30 * time.Second

type hardwareUsageSample struct {
	gpuUtilization  int
	gpuFreeMemory   uint64
	gpuAvailable    bool
	gpuDevices      []hardware.Device
	npuUtilization  int
	npuAvailable    bool
	cpuUtilization  int
	cpuAvailable    bool
	memoryUsage     int
	memoryAvailable bool
	// hostAvailableMB is valid only when memoryAvailable is set.
	hostAvailableMB uint64
	runtimeDevices  []hardware.Device
	runtimeProbe    bool
}

func currentHardwareUsage() hardwareUsageSample {
	gpu := hardware.CurrentGPUUsage()
	npuUtilization, npuAvailable := hardware.CurrentNPUUsage()
	system := hardware.CurrentSystemUsage()
	return hardwareUsageSample{
		gpuUtilization: gpu.Utilization, gpuFreeMemory: gpu.FreeMemoryMB, gpuAvailable: gpu.Available,
		gpuDevices:     gpu.Devices,
		npuUtilization: npuUtilization, npuAvailable: npuAvailable,
		cpuUtilization: system.CPUUtilization, cpuAvailable: system.CPUAvailable,
		memoryUsage: system.MemoryUtilization, memoryAvailable: system.MemoryAvailable,
		hostAvailableMB: system.AvailableMemoryMB,
	}
}

func fastScore(hw hardware.Info) float64 {
	return cluster.FastScore(hw)
}

func (c *telemetryComponent) telemetryTimestamp() time.Time {
	c.hwMu.RLock()
	defer c.hwMu.RUnlock()
	if len(c.gpuHistory) == 0 {
		return time.Time{}
	}
	return c.gpuHistory[len(c.gpuHistory)-1].Timestamp
}

func (c *telemetryComponent) hardwareSnapshot() hardware.Info {
	snapshot, _ := c.hardwareSnapshotVersioned()
	return snapshot
}

func (c *telemetryComponent) hardwareSnapshotVersioned() (hardware.Info, uint64) {
	c.refreshHardwareUsageIfStale()
	c.hwMu.RLock()
	defer c.hwMu.RUnlock()
	return c.hw, c.hwGeneration
}

func (c *telemetryComponent) hardwareTelemetryStale(now time.Time) bool {
	c.hwMu.RLock()
	if len(c.gpuHistory) == 0 {
		c.hwMu.RUnlock()
		return false
	}
	lastUpdated := c.gpuHistory[len(c.gpuHistory)-1].Timestamp
	c.hwMu.RUnlock()
	return lastUpdated.IsZero() || lastUpdated.After(now) || now.Sub(lastUpdated) > hardwareTelemetryStaleAfter
}

func (c *telemetryComponent) refreshHardwareUsageIfStale() {
	if c.hardwareUsageProbe == nil || !c.hardwareTelemetryStale(time.Now()) {
		return
	}
	c.hwRefreshMu.Lock()
	defer c.hwRefreshMu.Unlock()
	if c.hardwareTelemetryStale(time.Now()) {
		c.recordHardwareUsage(c.hardwareUsageProbe())
	}
}

func (c *telemetryComponent) refreshHardwareUsage() {
	if c.hardwareUsageProbe == nil {
		return
	}
	c.hwRefreshMu.Lock()
	defer c.hwRefreshMu.Unlock()
	c.recordHardwareUsage(c.hardwareUsageProbe())
}

func (c *telemetryComponent) recordHardwareUsage(usage hardwareUsageSample) {
	now := time.Now().UTC()
	sample := hardware.GPUUsageSample{
		Timestamp: now, Available: usage.gpuAvailable, Utilization: usage.gpuUtilization,
	}
	systemSample := hardware.SystemUsageSample{
		Timestamp: now, CPUAvailable: usage.cpuAvailable, CPUUtilization: usage.cpuUtilization,
		MemoryAvailable: usage.memoryAvailable, MemoryUtilization: usage.memoryUsage,
	}
	npuSample := hardware.NPUUsageSample{
		Timestamp: now, Available: usage.npuAvailable, Utilization: usage.npuUtilization,
	}
	c.hwMu.Lock()
	c.hw.GPUStatsAvailable = usage.gpuAvailable
	c.hw.GPUUtilization = usage.gpuUtilization
	c.hw.GPUMemoryFreeMB = usage.gpuFreeMemory
	// Runtime readings are applied afterwards and keep precedence for a GPU
	// both sources report.
	c.hw.Devices = refreshDeviceReadings(c.hw.Devices, &c.nvidiaDevices, usage.gpuDevices)
	if len(usage.gpuDevices) > 0 {
		c.hw.HasGPU = true
		if c.hw.GPUVendor == "" {
			c.hw.GPUVendor = "nvidia"
		}
	}
	if usage.runtimeProbe {
		hostAvailableMB := uint64(0)
		if usage.memoryAvailable {
			hostAvailableMB = usage.hostAvailableMB
		}
		readings := hardware.LimitUnifiedMemory(c.hw.Devices, usage.runtimeDevices, hostAvailableMB)
		c.hw.Devices = refreshDeviceReadings(c.hw.Devices, &c.runtimeDevices, readings)
		for _, device := range readings {
			switch device.Kind {
			case "gpu":
				c.hw.HasGPU = true
				if c.hw.GPUVendor == "" {
					c.hw.GPUVendor = device.Vendor
				}
			case "npu":
				c.hw.HasNPU = true
				if c.hw.NPUVendor == "" {
					c.hw.NPUVendor = device.Vendor
				}
			}
			if device.Kind == "gpu" && device.FreeMemoryMB > c.hw.GPUMemoryFreeMB {
				c.hw.GPUMemoryFreeMB = device.FreeMemoryMB
			}
		}
	}
	c.gpuHistory = appendGPUUsageSample(c.gpuHistory, sample)
	c.hw.NPUStatsAvailable = usage.npuAvailable
	c.hw.NPUUtilization = usage.npuUtilization
	c.npuHistory = appendNPUUsageSample(c.npuHistory, npuSample)
	c.hw.CPUStatsAvailable = usage.cpuAvailable
	c.hw.CPUUtilization = usage.cpuUtilization
	c.hw.MemoryStatsAvailable = usage.memoryAvailable
	c.hw.MemoryUsage = usage.memoryUsage
	c.systemHistory = appendSystemUsageSample(c.systemHistory, systemSample)
	c.hwGeneration++
	c.hwMu.Unlock()
}

// refreshDeviceReadings replaces one telemetry source's device readings. It
// first clears the free memory of every device the source reported last time,
// so a device the source no longer reports, or a failed probe, cannot keep a
// stale free-memory figure. previous holds those devices for the next call.
func refreshDeviceReadings(devices []hardware.Device, previous *[]hardware.Device, readings []hardware.Device) []hardware.Device {
	if len(*previous) == 0 && len(readings) == 0 {
		return devices
	}
	devices = hardware.ApplyRuntimeDevices(devices, *previous)
	devices = hardware.ApplyRuntimeDevices(devices, readings)
	*previous = append((*previous)[:0], readings...)
	for i := range *previous {
		(*previous)[i].FreeMemoryMB = 0
	}
	return devices
}

func (c *telemetryComponent) hardwareUsageLoopContext(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	c.refreshHardwareUsage()
	background.RunEvery(ctx, hardwareProbeInterval, func(context.Context) {
		c.refreshHardwareUsage()
	})
}

const gpuHistoryLimit = 60
const npuHistoryLimit = 60
const systemHistoryLimit = 60

func appendGPUUsageSample(history []hardware.GPUUsageSample, sample hardware.GPUUsageSample) []hardware.GPUUsageSample {
	if len(history) < gpuHistoryLimit {
		return append(history, sample)
	}
	copy(history, history[1:])
	history[len(history)-1] = sample
	return history
}

func appendNPUUsageSample(history []hardware.NPUUsageSample, sample hardware.NPUUsageSample) []hardware.NPUUsageSample {
	if len(history) < npuHistoryLimit {
		return append(history, sample)
	}
	copy(history, history[1:])
	history[len(history)-1] = sample
	return history
}

func appendSystemUsageSample(history []hardware.SystemUsageSample, sample hardware.SystemUsageSample) []hardware.SystemUsageSample {
	if len(history) < systemHistoryLimit {
		return append(history, sample)
	}
	copy(history, history[1:])
	history[len(history)-1] = sample
	return history
}

func (c *telemetryComponent) gpuHistorySnapshot() []hardware.GPUUsageSample {
	c.hwMu.RLock()
	defer c.hwMu.RUnlock()
	return append([]hardware.GPUUsageSample(nil), c.gpuHistory...)
}

func (c *telemetryComponent) npuHistorySnapshot() []hardware.NPUUsageSample {
	c.hwMu.RLock()
	defer c.hwMu.RUnlock()
	return append([]hardware.NPUUsageSample(nil), c.npuHistory...)
}

func (c *telemetryComponent) systemHistorySnapshot() []hardware.SystemUsageSample {
	c.hwMu.RLock()
	defer c.hwMu.RUnlock()
	return append([]hardware.SystemUsageSample(nil), c.systemHistory...)
}

func (a *Agent) telemetryTimestamp() time.Time {
	return a.telemetryComponent.telemetryTimestamp()
}
func (a *Agent) hardwareSnapshot() hardware.Info {
	return a.telemetryComponent.hardwareSnapshot()
}
func (a *Agent) gpuHistorySnapshot() []hardware.GPUUsageSample {
	return a.telemetryComponent.gpuHistorySnapshot()
}
func (a *Agent) npuHistorySnapshot() []hardware.NPUUsageSample {
	return a.telemetryComponent.npuHistorySnapshot()
}
func (a *Agent) systemHistorySnapshot() []hardware.SystemUsageSample {
	return a.telemetryComponent.systemHistorySnapshot()
}
