package hardware

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestNPUVendor(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "intel AI Boost", text: "Intel(R) Core(TM) Ultra 7 155H AI Boost", want: "intel-npu"},
		{name: "Intel IPU", text: "Intel IPU 6.0", want: "intel-npu"},
		{name: "qualcomm", text: "Qualcomm Snapdragon X Elite Hexagon NPU", want: "qualcomm-npu"},
		{name: "AMD XDNA 2", text: "AMD Ryzen AI XDNA 2 NPU", want: "amd-npu"},
		{name: "AMD XDNA driver", text: "amdxdna accelerator", want: "amd-npu"},
		{name: "hailo", text: "Hailo-8 AI Processor", want: "hailo-npu"},
		{name: "habana", text: "Intel Gaudi 2 AI accelerator", want: "habana"},
		{name: "generic NPU has unknown vendor", text: "Unknown NPU device", want: ""},
		{name: "IPU inside unrelated word", text: "Quipu sensor", want: ""},
		{name: "input device is not an NPU", text: "HID-compliant input device", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := npuVendor(tt.text); got != tt.want {
				t.Fatalf("npuVendor(%q) = %q, want %q", tt.text, got, tt.want)
			}
		})
	}
}

func TestNPUVendorFromPCI(t *testing.T) {
	tests := []struct {
		vendor string
		want   string
	}{
		{vendor: "0x8086", want: "intel-npu"},
		{vendor: "0x1022", want: "amd-npu"},
		{vendor: "0x17cb", want: "qualcomm-npu"},
		{vendor: "0xffff", want: ""},
	}
	for _, test := range tests {
		t.Run(test.vendor, func(t *testing.T) {
			if got := npuVendorFromPCI(test.vendor); got != test.want {
				t.Fatalf("npuVendorFromPCI(%q) = %q, want %q", test.vendor, got, test.want)
			}
		})
	}
}

func TestParseNVIDIAUsageUsesBusyAndAvailableGPU(t *testing.T) {
	usage := parseNVIDIAUsage([]byte("0, NVIDIA GeForce RTX 2070, 8192, 1024, 10\n1, NVIDIA RTX A4000, 16376, 4096, 70\n"))
	if !usage.Available || usage.Utilization != 70 || usage.FreeMemoryMB != 4096 {
		t.Fatalf("parseNVIDIAUsage aggregate = (%d, %d, %t), want (70, 4096, true)", usage.Utilization, usage.FreeMemoryMB, usage.Available)
	}
	want := []Device{
		{Kind: "gpu", Vendor: "nvidia", Name: "NVIDIA GeForce RTX 2070", Index: 0, MemoryMB: 8192, FreeMemoryMB: 1024, Backends: []string{"cuda", "vulkan"}},
		{Kind: "gpu", Vendor: "nvidia", Name: "NVIDIA RTX A4000", Index: 1, MemoryMB: 16376, FreeMemoryMB: 4096, Backends: []string{"cuda", "vulkan"}},
	}
	if !reflect.DeepEqual(usage.Devices, want) {
		t.Fatalf("parseNVIDIAUsage devices = %+v, want %+v", usage.Devices, want)
	}
}

func TestParseNVIDIAUsageDoesNotTreatUnknownAsIdle(t *testing.T) {
	usage := parseNVIDIAUsage([]byte("0, NVIDIA GeForce RTX 2070, 8192, [N/A], [N/A]\ninvalid"))
	if usage.Available || usage.Utilization != 0 || usage.FreeMemoryMB != 0 || len(usage.Devices) != 0 {
		t.Fatalf("invalid telemetry = %+v, want zero values and unavailable", usage)
	}
	// Unknown utilization does not make known free memory unknown.
	usage = parseNVIDIAUsage([]byte("0, NVIDIA GeForce RTX 2070, 8192, 6000, [N/A]\n"))
	if usage.Available || len(usage.Devices) != 1 || usage.Devices[0].FreeMemoryMB != 6000 {
		t.Fatalf("utilization-only gap = %+v, want one device reading and unavailable aggregate", usage)
	}
}

func TestParseNPUUsage(t *testing.T) {
	utilization, ok := parseNPUUsage("17.5\n84.2\n")
	if !ok || utilization != 84 {
		t.Fatalf("parseNPUUsage returned (%d, %t), want (84, true)", utilization, ok)
	}
}

func TestParseNPUUsageDoesNotTreatUnknownAsIdle(t *testing.T) {
	for _, output := range []string{"", "N/A", "101", "-1", "invalid"} {
		if utilization, ok := parseNPUUsage(output); ok || utilization != 0 {
			t.Fatalf("parseNPUUsage(%q) = (%d, %t), want (0, false)", output, utilization, ok)
		}
	}
}

func TestInfoJSONPreservesAvailableZeroUtilization(t *testing.T) {
	info := Info{
		GPUStatsAvailable: true,
		NPUStatsAvailable: true,
	}
	payload, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(payload, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"gpu_utilization_percent", "npu_utilization_percent"} {
		if value, ok := fields[key]; !ok || value != float64(0) {
			t.Errorf("%s = %v (present: %t), want zero retained in JSON", key, value, ok)
		}
	}
}

func TestPercentUsed(t *testing.T) {
	tests := []struct {
		name      string
		total     uint64
		available uint64
		want      int
		ok        bool
	}{
		{name: "valid", total: 100, available: 25, want: 75, ok: true},
		{name: "zero total", total: 0, available: 0},
		{name: "invalid available", total: 100, available: 101},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := percentUsed(tt.total, tt.available)
			if got != tt.want || ok != tt.ok {
				t.Fatalf("percentUsed(%d, %d) = (%d, %t), want (%d, %t)", tt.total, tt.available, got, ok, tt.want, tt.ok)
			}
		})
	}
}
