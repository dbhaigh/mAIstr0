package nodeagent

import (
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/hardware"
)

func TestRuntimeDeviceTelemetryRefreshAndFailure(t *testing.T) {
	component := newTelemetryComponent(hardware.Info{Devices: []hardware.Device{
		{Kind: "cpu", Name: "CPU", MemoryMB: 32768},
		{Kind: "gpu", Vendor: "amd", Name: "AMD GPU", Backends: []string{"vulkan"}},
	}})
	reading := []hardware.Device{{Kind: "gpu", Vendor: "amd", Name: "AMD GPU", MemoryMB: 8192, FreeMemoryMB: 6000, Backends: []string{"vulkan"}}}
	component.recordHardwareUsage(hardwareUsageSample{runtimeProbe: true, runtimeDevices: reading})
	if component.hw.Devices[1].FreeMemoryMB != 6000 || !component.hw.HasGPU {
		t.Fatalf("runtime telemetry=%+v", component.hw)
	}
	component.recordHardwareUsage(hardwareUsageSample{runtimeProbe: true})
	if component.hw.Devices[1].FreeMemoryMB != 0 || component.hw.Devices[0].MemoryMB != 32768 {
		t.Fatalf("failed runtime probe retained memory or changed RAM: %+v", component.hw.Devices)
	}
	reading[0].FreeMemoryMB = 4500
	component.recordHardwareUsage(hardwareUsageSample{runtimeProbe: true, runtimeDevices: reading})
	if component.hw.Devices[1].FreeMemoryMB != 4500 || len(component.hw.Devices) != 2 {
		t.Fatalf("fresh runtime telemetry=%+v", component.hw.Devices)
	}
}

func TestRuntimeTelemetryLimitsUnifiedMemoryToHostAvailable(t *testing.T) {
	// Values measured on a Radeon 890M: the runtime reported a 77452 MiB
	// driver budget while the host had 18240 MiB available.
	component := newTelemetryComponent(hardware.Info{Devices: []hardware.Device{
		{Kind: "cpu", Name: "CPU"},
		{Kind: "gpu", Vendor: "amd", Name: "AMD Radeon(TM) 890M Graphics", UnifiedMemory: true, Backends: []string{"vulkan"}},
		{Kind: "gpu", Vendor: "nvidia", Name: "NVIDIA GeForce RTX 2070", Index: 1, Backends: []string{"vulkan"}},
	}})
	readings := []hardware.Device{
		{Kind: "gpu", Vendor: "amd", Name: "AMD Radeon(TM) 890M Graphics", MemoryMB: 81528, FreeMemoryMB: 77452, Backends: []string{"vulkan"}},
		{Kind: "gpu", Vendor: "nvidia", Name: "NVIDIA GeForce RTX 2070", Index: 1, MemoryMB: 8192, FreeMemoryMB: 7000, Backends: []string{"vulkan"}},
	}
	for _, test := range []struct {
		name            string
		memoryAvailable bool
		hostAvailableMB uint64
		wantIntegrated  uint64
		wantAggregate   uint64
	}{
		{name: "host memory known", memoryAvailable: true, hostAvailableMB: 18240, wantIntegrated: 18240, wantAggregate: 18240},
		{name: "host memory unknown", hostAvailableMB: 18240, wantIntegrated: 0, wantAggregate: 7000},
		{name: "budget below host available", memoryAvailable: true, hostAvailableMB: 90000, wantIntegrated: 77452, wantAggregate: 77452},
	} {
		t.Run(test.name, func(t *testing.T) {
			component.recordHardwareUsage(hardwareUsageSample{
				memoryAvailable: test.memoryAvailable, hostAvailableMB: test.hostAvailableMB,
				runtimeProbe: true, runtimeDevices: readings,
			})
			devices := component.hw.Devices
			if len(devices) != 3 || devices[1].FreeMemoryMB != test.wantIntegrated ||
				devices[1].MemoryMB != 81528 || devices[2].FreeMemoryMB != 7000 {
				t.Fatalf("devices = %+v, want integrated free %d and discrete free 7000", devices, test.wantIntegrated)
			}
			if component.hw.GPUMemoryFreeMB != test.wantAggregate {
				t.Fatalf("GPU free memory = %d, want %d", component.hw.GPUMemoryFreeMB, test.wantAggregate)
			}
		})
	}
	if readings[0].FreeMemoryMB != 77452 {
		t.Fatalf("runtime reading was modified: %+v", readings[0])
	}
}

func TestNVIDIATelemetryRefreshesPerDeviceFreeMemory(t *testing.T) {
	gpu := func(free uint64) hardware.Device {
		return hardware.Device{
			Kind: "gpu", Vendor: "nvidia", Name: "NVIDIA GeForce RTX 2070", MemoryMB: 8192,
			FreeMemoryMB: free, Backends: []string{"cuda", "vulkan"},
		}
	}
	component := newTelemetryComponent(hardware.Info{HasGPU: true, GPUVendor: "nvidia", Devices: []hardware.Device{
		{Kind: "cpu", Name: "CPU"}, gpu(7800),
	}})
	steps := []struct {
		name   string
		sample hardwareUsageSample
		want   uint64
	}{
		{name: "model loaded", sample: hardwareUsageSample{gpuAvailable: true, gpuFreeMemory: 1200, gpuDevices: []hardware.Device{gpu(1200)}}, want: 1200},
		{name: "nvidia-smi failed", sample: hardwareUsageSample{}, want: 0},
		{name: "recovered", sample: hardwareUsageSample{gpuAvailable: true, gpuFreeMemory: 5000, gpuDevices: []hardware.Device{gpu(5000)}}, want: 5000},
		{
			name: "runtime keeps precedence",
			sample: hardwareUsageSample{
				gpuAvailable: true, gpuFreeMemory: 5000, gpuDevices: []hardware.Device{gpu(5000)},
				runtimeProbe: true, runtimeDevices: []hardware.Device{gpu(4800)},
			},
			want: 4800,
		},
	}
	for _, step := range steps {
		component.recordHardwareUsage(step.sample)
		devices := component.hw.Devices
		if len(devices) != 2 || devices[1].FreeMemoryMB != step.want || devices[1].MemoryMB != 8192 {
			t.Fatalf("%s: devices = %+v, want NVIDIA free memory %d", step.name, devices, step.want)
		}
	}
}

func TestHardwareSnapshotRefreshesStaleTelemetry(t *testing.T) {
	probeCalls := 0
	component := &telemetryComponent{
		hw: hardware.Info{GPUStatsAvailable: true, GPUUtilization: 4},
		gpuHistory: []hardware.GPUUsageSample{{
			Timestamp: time.Now().Add(-hardwareTelemetryStaleAfter - time.Second),
			Available: true, Utilization: 4,
		}},
		hardwareUsageProbe: func() hardwareUsageSample {
			probeCalls++
			return hardwareUsageSample{memoryUsage: 45, memoryAvailable: true}
		},
	}

	snapshot, generation := component.hardwareSnapshotVersioned()
	if probeCalls != 1 {
		t.Fatalf("stale snapshot triggered %d probes, want one", probeCalls)
	}
	if generation != 1 {
		t.Fatalf("hardware generation = %d, want 1 after refresh", generation)
	}
	if snapshot.GPUStatsAvailable {
		t.Fatal("unavailable fresh GPU stats remained marked available")
	}
	if snapshot.MemoryStatsAvailable != true || snapshot.MemoryUsage != 45 {
		t.Fatalf("fresh system memory usage = available %t, usage %d; want true, 45",
			snapshot.MemoryStatsAvailable, snapshot.MemoryUsage)
	}

	component.hardwareSnapshotVersioned()
	if probeCalls != 1 {
		t.Fatalf("fresh snapshot triggered another probe; total %d", probeCalls)
	}
}
