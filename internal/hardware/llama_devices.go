package hardware

import (
	"bufio"
	"bytes"
	"regexp"
	"strconv"
	"strings"
)

var llamaDeviceLine = regexp.MustCompile(`^\s*(Vulkan|CUDA|ROCm|XDNA)([0-9]+):\s+(.+)\s+\(([0-9]+) MiB, ([0-9]+) MiB free\)\s*$`)

// ParseLlamaDevices reads the runtime's actual per-device memory, not host RAM.
func ParseLlamaDevices(output []byte) []Device {
	devices := []Device{}
	scanner := bufio.NewScanner(bytes.NewReader(output))
	for scanner.Scan() {
		match := llamaDeviceLine.FindStringSubmatch(scanner.Text())
		if match == nil {
			continue
		}
		index, err := strconv.Atoi(match[2])
		if err != nil {
			continue
		}
		total, totalErr := strconv.ParseUint(match[4], 10, 64)
		free, freeErr := strconv.ParseUint(match[5], 10, 64)
		if totalErr != nil || freeErr != nil || total == 0 || free > total {
			continue
		}
		kind := deviceGPU
		backend := strings.ToLower(match[1])
		vendor := gpuVendor("", match[3])
		if backend == "xdna" {
			kind, vendor = deviceNPU, "amd-npu"
		}
		devices = append(devices, Device{
			Kind: kind, Vendor: vendor, Name: strings.TrimSpace(match[3]), Index: index,
			MemoryMB: total, FreeMemoryMB: free, Backends: []string{backend},
		})
	}
	if len(devices) == 0 {
		return devices
	}
	return ApplyRuntimeDevices(nil, devices)
}

// ApplyRuntimeDevices replaces accelerator readings from a successful runtime probe.
func ApplyRuntimeDevices(existing, runtimeDevices []Device) []Device {
	result := append([]Device(nil), existing...)
	for _, device := range runtimeDevices {
		if i := runtimeDeviceMatch(result, runtimeDevices, device); i >= 0 {
			result[i].FreeMemoryMB = device.FreeMemoryMB
			result[i].MemoryMB = device.MemoryMB
			result[i].Backends = uniqueStrings(append(append([]string(nil), result[i].Backends...), device.Backends...))
			continue
		}
		result = append(result, device)
	}
	return result
}

// LimitUnifiedMemory caps runtime readings for devices that allocate from host
// RAM. A runtime's free-memory figure for an integrated GPU is a driver budget,
// not memory currently available, so it is limited to hostAvailableMB; callers
// pass zero when host memory is unknown. Inputs are not modified.
func LimitUnifiedMemory(inventory, readings []Device, hostAvailableMB uint64) []Device {
	var limited []Device
	for i, reading := range readings {
		if reading.FreeMemoryMB <= hostAvailableMB {
			continue
		}
		match := runtimeDeviceMatch(inventory, readings, reading)
		if match < 0 || !inventory[match].UnifiedMemory {
			continue
		}
		if limited == nil {
			limited = append([]Device(nil), readings...)
		}
		limited[i].FreeMemoryMB = hostAvailableMB
	}
	if limited == nil {
		return readings
	}
	return limited
}

// runtimeDeviceMatch returns the inventory entry a runtime reading refreshes:
// the only same-kind entry with the reading's name when the probe reports that
// name once, otherwise the first same device at the reading's index, or -1.
func runtimeDeviceMatch(inventory, readings []Device, reading Device) int {
	nameMatches, runtimeNameMatches := 0, 0
	nameIndex := -1
	for i, candidate := range inventory {
		if candidate.Kind == reading.Kind && strings.EqualFold(candidate.Name, reading.Name) {
			nameMatches++
			nameIndex = i
		}
	}
	for _, candidate := range readings {
		if candidate.Kind == reading.Kind && strings.EqualFold(candidate.Name, reading.Name) {
			runtimeNameMatches++
		}
	}
	for i := range inventory {
		if (nameMatches == 1 && runtimeNameMatches == 1 && i == nameIndex) ||
			(inventory[i].Index == reading.Index && sameDevice(inventory[i], reading)) {
			return i
		}
	}
	return -1
}
