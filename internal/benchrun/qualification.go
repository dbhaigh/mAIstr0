// Package benchrun qualification.go implements hardware-backed performance
// qualification with comparative evaluation and regression thresholds.
package benchrun

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/hardware"
)

// QualificationConfig defines the complete benchmark matrix for hardware qualification.
type QualificationConfig struct {
	// Hardware identifies the host configuration being qualified.
	Hardware HardwareProfile `json:"hardware"`

	// Engine describes the inference engine configuration.
	Engine EngineProfile `json:"engine"`

	// Model describes the model configuration.
	Model ModelProfile `json:"model"`

	// Topology describes the cluster topology.
	Topology TopologyProfile `json:"topology"`

	// Targets defines the execution paths (direct, single-router, multi-router).
	Targets []Target `json:"targets"`

	// Workloads defines the benchmark matrix.
	Workloads []Workload `json:"workloads"`

	// Repetitions is the number of benchmark repetitions per workload.
	Repetitions int `json:"repetitions"`

	// TimeoutMS is the per-request timeout in milliseconds.
	TimeoutMS int `json:"timeout_ms"`
}

// HardwareProfile records the host hardware configuration.
type HardwareProfile struct {
	OS          string   `json:"os"`
	Arch        string   `json:"arch"`
	CPUCores    int      `json:"cpu_cores"`
	TotalRAMMB  uint64   `json:"total_ram_mb"`
	HasGPU      bool     `json:"has_gpu"`
	GPUVendor   string   `json:"gpu_vendor,omitempty"`
	GPUModel    string   `json:"gpu_model,omitempty"`
	GPUVRAMMB   uint64   `json:"gpu_vram_mb,omitempty"`
	HasNPU      bool     `json:"has_npu"`
	NPUVendor   string   `json:"npu_vendor,omitempty"`
	NPUModel    string   `json:"npu_model,omitempty"`
	Devices     []string `json:"devices"`
	NUMANodes   []int    `json:"numa_nodes,omitempty"`
}

// EngineProfile records the inference engine configuration.
type EngineProfile struct {
	Name            string            `json:"name"`
	Version         string            `json:"version"`
	BuildFlags      string            `json:"build_flags"`
	RuntimeSettings map[string]string `json:"runtime_settings"`
}

// ModelProfile records the model configuration.
type ModelProfile struct {
	Name           string `json:"name"`
	Revision       string `json:"revision"`
	Format         string `json:"format"`
	Quantization   string `json:"quantization"`
	ContextSize    int    `json:"context_size"`
	ParametersB    int    `json:"parameters_b"`
	FileSizeBytes  int64  `json:"file_size_bytes"`
	FileHashSHA256 string `json:"file_hash_sha256"`
}

// TopologyProfile records the cluster topology.
type TopologyProfile struct {
	Name             string   `json:"name"`
	NodeCount        int      `json:"node_count"`
	NodeIDs           []string `json:"node_ids"`
	NetworkInterface string   `json:"network_interface"`
	NetworkSpeedGbps  float64  `json:"network_speed_gbps"`
	ShardSplit        []int  `json:"shard_split,omitempty"`
}

// ComparativeResult captures comparison between different execution paths.
type ComparativeResult struct {
	Workload          string              `json:"workload"`
	Direct            *Result             `json:"direct,omitempty"`
	SingleRouter      *Result             `json:"single_router,omitempty"`
	MultiRouter       *Result             `json:"multi_router,omitempty"`
	DirectVsSingle    float64             `json:"direct_vs_single_percent"`
	DirectVsMulti     float64             `json:"direct_vs_multi_percent"`
	SingleVsMulti     float64             `json:"single_vs_multi_percent"`
}

// QualificationMatrix defines the hardware qualification matrix.
type QualificationMatrix struct {
	SchemaVersion int                `json:"schema_version"`
	GeneratedUTC  time.Time          `json:"generated_utc"`
	Combinations  []MatrixCombination `json:"combinations"`
}

// MatrixCombination represents one tested hardware/engine/model/topology combination.
type MatrixCombination struct {
	ID           string            `json:"id"`
	Hardware     HardwareProfile  `json:"hardware"`
	Engine       EngineProfile    `json:"engine"`
	Model        ModelProfile     `json:"model"`
	Topology     TopologyProfile `json:"topology"`
	Status       string           `json:"status"`
	Evidence     string           `json:"evidence"`
	Limitations  string           `json:"limitations"`
}

// RegressionThreshold defines performance regression thresholds.
type RegressionThreshold struct {
	SchemaVersion int                `json:"schema_version"`
	GeneratedUTC  time.Time          `json:"generated_utc"`
	Thresholds    []ThresholdEntry  `json:"thresholds"`
}

// ThresholdEntry defines a single regression threshold.
type ThresholdEntry struct {
	Workload      string  `json:"workload"`
	Metric        string  `json:"metric"`
	Baseline      float64 `json:"baseline"`
	Threshold     float64 `json:"threshold_percent"`
	Current       float64 `json:"current"`
	Violation     bool    `json:"violation"`
}

// HardwareSampler captures periodic hardware utilization during benchmark execution.
type HardwareSampler struct {
	interval time.Duration
	stop     chan struct{}
	stopped  chan struct{}
	samples  []HardwareSample
}

// HardwareSample captures periodic hardware utilization during benchmark execution.
type HardwareSample struct {
	TimestampMS        int64   `json:"timestamp_ms"`
	CPUUtilization     float64 `json:"cpu_utilization_percent"`
	GPUUtilization     float64 `json:"gpu_utilization_percent,omitempty"`
	GPUMemoryFreeMB    uint64  `json:"gpu_memory_free_mb,omitempty"`
	NPUUtilization     float64 `json:"npu_utilization_percent,omitempty"`
	MemoryUsageMB      uint64  `json:"memory_usage_mb"`
	NetworkThroughputMbps float64 `json:"network_throughput_mbps,omitempty"`
}

// NewHardwareSampler creates a sampler that captures hardware utilization at the given interval.
func NewHardwareSampler(interval time.Duration) *HardwareSampler {
	return &HardwareSampler{
		interval: interval,
		stop:     make(chan struct{}),
		stopped:  make(chan struct{}),
		samples:  make([]HardwareSample, 0),
	}
}

// Start begins sampling hardware utilization in the background.
func (s *HardwareSampler) Start() {
	go func() {
		defer close(s.stopped)
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.capture()
			case <-s.stop:
				return
			}
		}
	}()
}

// Stop halts sampling and waits for the sampler to finish.
func (s *HardwareSampler) Stop() {
	close(s.stop)
	<-s.stopped
}

// capture records one hardware utilization snapshot.
func (s *HardwareSampler) capture() {
	sample := HardwareSample{
		TimestampMS: time.Now().UnixMilli(),
	}

	// Capture CPU and memory utilization
	systemUsage := hardware.CurrentSystemUsage()
	if systemUsage.CPUAvailable {
		sample.CPUUtilization = float64(systemUsage.CPUUtilization)
	}
	if systemUsage.MemoryAvailable {
		sample.MemoryUsageMB = systemUsage.AvailableMemoryMB
	}

	// Capture GPU utilization
	gpuUsage := hardware.CurrentGPUUsage()
	if gpuUsage.Available {
		sample.GPUUtilization = float64(gpuUsage.Utilization)
		sample.GPUMemoryFreeMB = gpuUsage.FreeMemoryMB
	}

	// Capture NPU utilization
	npuUtil, npuAvailable := hardware.CurrentNPUUsage()
	if npuAvailable {
		sample.NPUUtilization = float64(npuUtil)
	}

	// Network throughput would require platform-specific sampling
	// For now, leave it as 0 (unavailable)

	s.samples = append(s.samples, sample)
}

// Samples returns all captured hardware samples.
func (s *HardwareSampler) Samples() []HardwareSample {
	return s.samples
}

// GenerateComparativeAnalysis compares results across different execution paths.
func GenerateComparativeAnalysis(results []Result) []ComparativeResult {
	comparative := make([]ComparativeResult, 0)

	// Group results by workload
	workloadGroups := make(map[string][]Result)
	for _, result := range results {
		workloadGroups[result.Workload.Name] = append(workloadGroups[result.Workload.Name], result)
	}

	for workload, group := range workloadGroups {
		comp := ComparativeResult{
			Workload: workload,
		}

		// Find direct, single router, and multi router results
		for _, result := range group {
			switch result.Target {
			case "direct":
				comp.Direct = &result
			case "single_router":
				comp.SingleRouter = &result
			case "multi_router":
				comp.MultiRouter = &result
			}
		}

		// Calculate percentage differences
		if comp.Direct != nil && comp.SingleRouter != nil {
			comp.DirectVsSingle = calculatePercentDifference(*comp.Direct.Completion.MeanMS, *comp.SingleRouter.Completion.MeanMS)
		}
		if comp.Direct != nil && comp.MultiRouter != nil {
			comp.DirectVsMulti = calculatePercentDifference(*comp.Direct.Completion.MeanMS, *comp.MultiRouter.Completion.MeanMS)
		}
		if comp.SingleRouter != nil && comp.MultiRouter != nil {
			comp.SingleVsMulti = calculatePercentDifference(*comp.SingleRouter.Completion.MeanMS, *comp.MultiRouter.Completion.MeanMS)
		}

		comparative = append(comparative, comp)
	}

	return comparative
}

// calculatePercentDifference returns the percentage difference between baseline and current.
func calculatePercentDifference(baseline, current float64) float64 {
	if baseline == 0 {
		return 0
	}
	return 100 * (current - baseline) / baseline
}

// WriteQualificationReport writes the qualification report to a JSON file.
func WriteQualificationReport(report QualificationMatrix, path string) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal report: %w", err)
	}

	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write report: %w", err)
	}

	return nil
}

// ReadQualificationReport reads a qualification report from a JSON file.
func ReadQualificationReport(path string) (QualificationMatrix, error) {
	var report QualificationMatrix

	data, err := os.ReadFile(path)
	if err != nil {
		return report, fmt.Errorf("read report: %w", err)
	}

	if err := json.Unmarshal(data, &report); err != nil {
		return report, fmt.Errorf("unmarshal report: %w", err)
	}

	return report, nil
}

// WriteComparativeReport writes comparative results to a JSON file.
func WriteComparativeReport(results []ComparativeResult, path string) error {
	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal comparative report: %w", err)
	}

	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write comparative report: %w", err)
	}

	return nil
}

// WriteHardwareSamples writes hardware utilization samples to a JSON file.
func WriteHardwareSamples(samples []HardwareSample, path string) error {
	data, err := json.MarshalIndent(samples, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal hardware samples: %w", err)
	}

	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write hardware samples: %w", err)
	}

	return nil
}

// WriteRegressionThresholds writes regression thresholds to a JSON file.
func WriteRegressionThresholds(thresholds RegressionThreshold, path string) error {
	data, err := json.MarshalIndent(thresholds, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal regression thresholds: %w", err)
	}

	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write regression thresholds: %w", err)
	}

	return nil
}

// GenerateHTMLReport generates an HTML performance report from qualification results.
func GenerateHTMLReport(matrix QualificationMatrix, comparative []ComparativeResult, thresholds RegressionThreshold) string {
	var sb strings.Builder

	sb.WriteString(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>mAIstr0 Hardware Qualification Report</title>
<style>
body { font-family: system-ui, sans-serif; margin: 2rem; line-height: 1.6; }
h1, h2, h3 { color: #333; }
table { border-collapse: collapse; width: 100%; margin: 1rem 0; }
th, td { border: 1px solid #ddd; padding: 0.5rem; text-align: left; }
th { background-color: #f5f5f5; }
.violation { background-color: #ffebee; }
.pass { background-color: #e8f5e9; }
</style>
</head>
<body>
<h1>mAIstr0 Hardware Qualification Report</h1>
<p>Generated: `)

	sb.WriteString(matrix.GeneratedUTC.Format(time.RFC3339))
	sb.WriteString(`</p>

<h2>Qualification Matrix</h2>
<table>
<tr><th>ID</th><th>Status</th><th>Evidence</th><th>Limitations</th></tr>
`)

	for _, combo := range matrix.Combinations {
		sb.WriteString(`<tr><td>`)
		sb.WriteString(combo.ID)
		sb.WriteString(`</td><td>`)
		sb.WriteString(combo.Status)
		sb.WriteString(`</td><td>`)
		sb.WriteString(combo.Evidence)
		sb.WriteString(`</td><td>`)
		sb.WriteString(combo.Limitations)
		sb.WriteString(`</td></tr>
`)
	}

	sb.WriteString(`</table>

<h2>Comparative Analysis</h2>
<table>
<tr><th>Workload</th><th>Direct vs Single (%)</th><th>Direct vs Multi (%)</th><th>Single vs Multi (%)</th></tr>
`)

	for _, comp := range comparative {
		sb.WriteString(`<tr><td>`)
		sb.WriteString(comp.Workload)
		sb.WriteString(`</td><td>`)
		sb.WriteString(fmt.Sprintf("%.2f", comp.DirectVsSingle))
		sb.WriteString(`</td><td>`)
		sb.WriteString(fmt.Sprintf("%.2f", comp.DirectVsMulti))
		sb.WriteString(`</td><td>`)
		sb.WriteString(fmt.Sprintf("%.2f", comp.SingleVsMulti))
		sb.WriteString(`</td></tr>
`)
	}

	sb.WriteString(`</table>

<h2>Regression Thresholds</h2>
<table>
<tr><th>Workload</th><th>Metric</th><th>Baseline</th><th>Threshold (%)</th><th>Current</th><th>Status</th></tr>
`)

	for _, threshold := range thresholds.Thresholds {
		sb.WriteString(`<tr class="`)
		if threshold.Violation {
			sb.WriteString(`violation`)
		} else {
			sb.WriteString(`pass`)
		}
		sb.WriteString(`"><td>`)
		sb.WriteString(threshold.Workload)
		sb.WriteString(`</td><td>`)
		sb.WriteString(threshold.Metric)
		sb.WriteString(`</td><td>`)
		sb.WriteString(fmt.Sprintf("%.2f", threshold.Baseline))
		sb.WriteString(`</td><td>`)
		sb.WriteString(fmt.Sprintf("%.2f", threshold.Threshold))
		sb.WriteString(`</td><td>`)
		sb.WriteString(fmt.Sprintf("%.2f", threshold.Current))
		sb.WriteString(`</td><td>`)
		if threshold.Violation {
			sb.WriteString(`VIOLATION`)
		} else {
			sb.WriteString(`PASS`)
		}
		sb.WriteString(`</td></tr>
`)
	}

	sb.WriteString(`</table>
</body>
</html>`)

	return sb.String()
}

// WriteHTMLReport generates and writes an HTML performance report.
func WriteHTMLReport(matrix QualificationMatrix, comparative []ComparativeResult, thresholds RegressionThreshold, path string) error {
	html := GenerateHTMLReport(matrix, comparative, thresholds)
	if err := os.WriteFile(path, []byte(html), 0644); err != nil {
		return fmt.Errorf("write HTML report: %w", err)
	}
	return nil
}