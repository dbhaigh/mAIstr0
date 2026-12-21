// Package hardware detects local machine capabilities used to score a node
// for LLM engine/model suitability (CPU, RAM, GPU and NPU presence).
package hardware

import (
	"bytes"
	"context"
	"encoding/csv"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// GPUUsageSample is one five-second GPU telemetry snapshot. Utilization is
// aggregated across detected NVIDIA GPUs and is only meaningful when Available.
type GPUUsageSample struct {
	Timestamp   time.Time `json:"timestamp"`
	Available   bool      `json:"available"`
	Utilization int       `json:"utilization_percent"`
}

// NPUUsageSample is one five-second NPU telemetry snapshot. Utilization is
// only meaningful when Available.
type NPUUsageSample struct {
	Timestamp   time.Time `json:"timestamp"`
	Available   bool      `json:"available"`
	Utilization int       `json:"utilization_percent"`
}

// SystemUsageSample is a five-second sample of host CPU and memory pressure.
type SystemUsageSample struct {
	Timestamp         time.Time `json:"timestamp"`
	CPUAvailable      bool      `json:"cpu_available"`
	CPUUtilization    int       `json:"cpu_utilization_percent"`
	MemoryAvailable   bool      `json:"memory_available"`
	MemoryUtilization int       `json:"memory_usage_percent"`
}

// Device describes one CPU or accelerator exposed by the host.
type Device struct {
	Kind          string   `json:"kind"`
	Vendor        string   `json:"vendor,omitempty"`
	Name          string   `json:"name,omitempty"`
	Index         int      `json:"index"`
	MemoryMB      uint64   `json:"memory_mb,omitempty"`
	FreeMemoryMB  uint64   `json:"free_memory_mb,omitempty"`
	UnifiedMemory bool     `json:"unified_memory,omitempty"`
	Driver        string   `json:"driver,omitempty"`
	Backends      []string `json:"backends,omitempty"`
}

// NetworkLink describes one network interface and its advertised link speed.
type NetworkLink struct {
	Name      string `json:"name"`
	SpeedMbps uint64 `json:"speed_mbps,omitempty"`
	RDMA      bool   `json:"rdma,omitempty"`
	Trusted   bool   `json:"trusted,omitempty"`
}

// Info describes the detected capabilities of the host machine.
type Info struct {
	OS                   string        `json:"os"`
	Arch                 string        `json:"arch"`
	CPUCores             int           `json:"cpu_cores"`
	CPUStatsAvailable    bool          `json:"cpu_stats_available"`
	CPUUtilization       int           `json:"cpu_utilization_percent,omitempty"`
	TotalRAMMB           uint64        `json:"total_ram_mb"`
	MemoryStatsAvailable bool          `json:"memory_stats_available"`
	MemoryUsage          int           `json:"memory_usage_percent,omitempty"`
	HasGPU               bool          `json:"has_gpu"`
	GPUVendor            string        `json:"gpu_vendor,omitempty"`
	GPUStatsAvailable    bool          `json:"gpu_stats_available"`
	GPUUtilization       int           `json:"gpu_utilization_percent"`
	GPUMemoryFreeMB      uint64        `json:"gpu_memory_free_mb,omitempty"`
	HasNPU               bool          `json:"has_npu"`
	NPUVendor            string        `json:"npu_vendor,omitempty"`
	NPUStatsAvailable    bool          `json:"npu_stats_available"`
	NPUUtilization       int           `json:"npu_utilization_percent"`
	Devices              []Device      `json:"devices,omitempty"`
	NUMANodes            []int         `json:"numa_nodes,omitempty"`
	NetworkLinks         []NetworkLink `json:"network_links,omitempty"`
	Score                float64       `json:"score"`
}

// Detect gathers hardware information about the current host.
func Detect() Info {
	info := Info{
		OS:       runtime.GOOS,
		Arch:     runtime.GOARCH,
		CPUCores: runtime.NumCPU(),
	}
	info.TotalRAMMB = totalMemoryMB()
	info.Devices, info.NUMANodes, info.NetworkLinks = detectHardwareInventory(systemDeviceProbe{}, info.OS, info.Arch)
	populateLegacyDeviceFields(&info)
	info.Score = computeScore(info)
	return info
}

// GPUUsage is one nvidia-smi reading. Utilization and FreeMemoryMB are the
// busiest GPU's utilization and the largest per-GPU free memory, meaningful
// only when Available. Devices carries each GPU's current memory with the
// identity Detect reports, so callers can refresh per-device placement inputs.
type GPUUsage struct {
	Utilization  int
	FreeMemoryMB uint64
	Available    bool
	Devices      []Device
}

// CurrentGPUUsage returns current NVIDIA GPU utilization and free memory when
// nvidia-smi is available. Other GPU vendors remain unknown rather than being
// reported as idle.
func CurrentGPUUsage() GPUUsage {
	if _, err := exec.LookPath("nvidia-smi"); err != nil {
		// Keep missing hardware or tooling distinct from an idle GPU.
		return GPUUsage{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := newHardwareCommand(ctx, "nvidia-smi", "--query-gpu="+nvidiaDeviceQuery+",utilization.gpu", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return GPUUsage{}
	}
	return parseNVIDIAUsage(out)
}

// CurrentNPUUsage returns current NPU utilization when the operating system
// exposes NPU utilization performance counters. Unsupported or unavailable
// telemetry is reported as unavailable, not as an idle accelerator.
func CurrentNPUUsage() (utilization int, available bool) {
	return currentNPUUsage()
}

// SystemUsage is one reading of host CPU and memory pressure. Each value is
// meaningful only when its matching availability flag is set.
type SystemUsage struct {
	CPUUtilization    int
	CPUAvailable      bool
	MemoryUtilization int
	MemoryAvailable   bool
	// AvailableMemoryMB is host RAM the OS can allocate without swapping.
	AvailableMemoryMB uint64
}

// CurrentSystemUsage returns host CPU and memory utilization where the
// operating system exposes reliable counters.
func CurrentSystemUsage() SystemUsage {
	return currentSystemUsage()
}

func percentUsed(total, available uint64) (int, bool) {
	if total == 0 || available > total {
		return 0, false
	}
	return int((total - available) * 100 / total), true
}

// parseNVIDIAUsage reads nvidiaDeviceQuery rows followed by utilization.gpu.
// A row with known free memory refreshes its device; only rows that also
// report utilization contribute to the aggregate.
func parseNVIDIAUsage(output []byte) GPUUsage {
	var usage GPUUsage
	reader := csv.NewReader(bytes.NewReader(output))
	for {
		fields, err := reader.Read()
		if err != nil {
			break
		}
		if len(fields) < 5 {
			continue
		}
		device, ok := nvidiaDevice(fields)
		if !ok {
			continue
		}
		free, err := strconv.ParseUint(strings.TrimSpace(fields[3]), 10, 64)
		if err != nil {
			continue
		}
		usage.Devices = append(usage.Devices, device)
		util, err := strconv.Atoi(strings.TrimSpace(fields[4]))
		if err != nil || util < 0 || util > 100 {
			continue
		}
		if !usage.Available || util > usage.Utilization {
			usage.Utilization = util
		}
		if !usage.Available || free > usage.FreeMemoryMB {
			usage.FreeMemoryMB = free
		}
		usage.Available = true
	}
	return usage
}

func parseNPUUsage(output string) (int, bool) {
	maxUtilization := 0.0
	found := false
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		utilization, err := strconv.ParseFloat(strings.TrimSpace(line), 64)
		if err != nil || utilization < 0 || utilization > 100 {
			continue
		}
		if !found || utilization > maxUtilization {
			maxUtilization = utilization
		}
		found = true
	}
	if !found {
		return 0, false
	}
	return int(maxUtilization + 0.5), true
}

// computeScore produces a single relative capability score used by the
// scheduler to rank nodes when hardware is the deciding factor.
func computeScore(info Info) float64 {
	score := float64(info.CPUCores) * 1.0
	score += float64(info.TotalRAMMB) / 1024.0 * 0.5 // reward per GB of RAM
	if info.HasGPU {
		score += 25 // large boost, GPU-accelerated inference is far faster
	}
	if info.HasNPU {
		score += 30 // prefer nodes with a neural accelerator for compatible servers
	}
	return score
}
