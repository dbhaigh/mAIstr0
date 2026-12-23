package benchrun

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func qualificationReport() Report {
	result := func(target string, meanMS float64) Result {
		m := meanMS
		return Result{
			Target:            target,
			Workload:          Workload{Name: "smoke"},
			DurationMS:        100,
			Completed:         4,
			Completion:        Distribution{Samples: 4, MeanMS: &m},
			ProcessAllocBytes: 4096,
			ProcessMallocs:    64,
		}
	}
	return Report{SchemaVersion: 1, Results: []Result{result("direct", 10), result("single_router", 11), result("multi_router", 12)}}
}

func TestWriteReadQualificationReportRoundTrip(t *testing.T) {
	matrix := BuildQualificationMatrix(qualificationReport())
	if len(matrix.Combinations) != 3 {
		t.Fatalf("matrix entries = %d, want 3", len(matrix.Combinations))
	}
	path := filepath.Join(t.TempDir(), "qualification-matrix.json")
	if err := WriteQualificationReport(matrix, path); err != nil {
		t.Fatal(err)
	}
	read, err := ReadQualificationReport(path)
	if err != nil {
		t.Fatal(err)
	}
	if read.SchemaVersion != matrix.SchemaVersion || len(read.Combinations) != len(matrix.Combinations) {
		t.Fatalf("round trip mismatch: %+v vs %+v", read, matrix)
	}
	if read.Combinations[0].ID != matrix.Combinations[0].ID || read.Combinations[0].Status != matrix.Combinations[0].Status {
		t.Fatalf("entry mismatch: %+v vs %+v", read.Combinations[0], matrix.Combinations[0])
	}
}

func TestQualificationMatrixMarksFailedResults(t *testing.T) {
	report := qualificationReport()
	report.Results[1].Errors = 2
	matrix := BuildQualificationMatrix(report)
	if matrix.Combinations[1].Status != "failed" {
		t.Fatalf("status = %q, want failed", matrix.Combinations[1].Status)
	}
	if matrix.Combinations[0].Status != "completed" {
		t.Fatalf("status = %q, want completed", matrix.Combinations[0].Status)
	}
}

func TestComparativeAnalysisPercentages(t *testing.T) {
	comparative := GenerateComparativeAnalysis(qualificationReport().Results)
	if len(comparative) != 1 {
		t.Fatalf("workload groups = %d, want 1", len(comparative))
	}
	comp := comparative[0]
	if comp.Direct == nil || comp.SingleRouter == nil || comp.MultiRouter == nil {
		t.Fatalf("missing execution path results: %+v", comp)
	}
	// direct mean 10, single 11 => +10%; direct vs multi 12 => +20%; single vs multi => ~+9.09%
	if diff := comp.DirectVsSingle; diff < 9.9 || diff > 10.1 {
		t.Fatalf("DirectVsSingle = %.2f, want ~10", diff)
	}
	if diff := comp.DirectVsMulti; diff < 19.9 || diff > 20.1 {
		t.Fatalf("DirectVsMulti = %.2f, want ~20", diff)
	}
	if diff := comp.SingleVsMulti; diff < 8.9 || diff > 9.2 {
		t.Fatalf("SingleVsMulti = %.2f, want ~9.09", diff)
	}
}

func TestComparativeAnalysisToleratesMissingMeans(t *testing.T) {
	// A result with no completion samples has a nil MeanMS; comparative
	// analysis must not panic.
	report := Report{Results: []Result{
		{Target: "direct", Workload: Workload{Name: "smoke"}},
		{Target: "single_router", Workload: Workload{Name: "smoke"}, Completion: Distribution{Samples: 1}},
	}}
	comparative := GenerateComparativeAnalysis(report.Results)
	if len(comparative) != 1 {
		t.Fatalf("workload groups = %d, want 1", len(comparative))
	}
}

func TestWriteComparativeReportAndSamples(t *testing.T) {
	dir := t.TempDir()
	comparative := GenerateComparativeAnalysis(qualificationReport().Results)
	compPath := filepath.Join(dir, "comparative-analysis.json")
	if err := WriteComparativeReport(comparative, compPath); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(compPath)
	if err != nil {
		t.Fatal(err)
	}
	var round []ComparativeResult
	if err := json.Unmarshal(data, &round); err != nil {
		t.Fatal(err)
	}
	if len(round) != 1 {
		t.Fatalf("decoded %d groups, want 1", len(round))
	}

	samples := []HardwareSample{{TimestampMS: 1, CPUUtilization: 42.5, MemoryUsageMB: 1024}}
	samplePath := filepath.Join(dir, "hardware-samples.json")
	if err := WriteHardwareSamples(samples, samplePath); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	var decoded []HardwareSample
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 1 || decoded[0].CPUUtilization != 42.5 {
		t.Fatalf("samples round trip mismatch: %+v", decoded)
	}
}

func TestHardwareSamplerLifecycle(t *testing.T) {
	sampler := NewHardwareSampler(5 * time.Millisecond)
	sampler.Start()
	sampler.Start() // idempotent: must not double-start
	time.Sleep(30 * time.Millisecond)
	sampler.Stop()
	sampler.Stop() // safe to call twice
	samples := sampler.Samples()
	if len(samples) == 0 {
		t.Fatal("expected at least one sample after 30ms at 5ms interval")
	}
	for i := 1; i < len(samples); i++ {
		if samples[i].TimestampMS < samples[i-1].TimestampMS {
			t.Fatal("samples not ordered by timestamp")
		}
	}
}

func TestEvaluateRegressionThresholdsViolationAndFloors(t *testing.T) {
	baseline := qualificationReport()
	current := qualificationReport()
	// Push the direct workload 20% above baseline on completion mean.
	mean := 12.0
	current.Results[0].Completion.MeanMS = &mean
	policy := DefaultThresholdPolicy()
	out := EvaluateRegressionThresholds(baseline, current, policy)
	if len(out.Thresholds) == 0 {
		t.Fatal("no threshold entries produced")
	}
	var timingViolation *ThresholdEntry
	for i := range out.Thresholds {
		entry := &out.Thresholds[i]
		if entry.Workload == "direct/smoke" && entry.Metric == "completion_mean_ms" {
			timingViolation = entry
		}
		if entry.Metric != "completion_mean_ms" && entry.Violation {
			t.Fatalf("allocation metric below floors reported as violation: %+v", entry)
		}
	}
	if timingViolation == nil {
		t.Fatal("missing direct/smoke completion_mean_ms entry")
	}
	if !timingViolation.Violation {
		t.Fatalf("20%% latency regression not flagged: %+v", *timingViolation)
	}
}

func TestEvaluateRegressionThresholdsFloorSuppressesNoise(t *testing.T) {
	// Values below the documented absolute floors must never violate even when
	// the ratio grows: timing floor is 1000 ns = 0.001 ms, allocation floors are
	// 1 MiB and 100 mallocs.
	baseline := Report{Results: []Result{{
		Target: "direct", Workload: Workload{Name: "tiny"},
		Completion:        Distribution{Samples: 2, MeanMS: ptr(0.0001)},
		ProcessAllocBytes: 10, ProcessMallocs: 5,
	}}}
	current := Report{Results: []Result{{
		Target: "direct", Workload: Workload{Name: "tiny"},
		Completion:        Distribution{Samples: 2, MeanMS: ptr(0.0005)},
		ProcessAllocBytes: 50, ProcessMallocs: 25,
	}}}
	out := EvaluateRegressionThresholds(baseline, current, DefaultThresholdPolicy())
	if len(out.Thresholds) == 0 {
		t.Fatal("no threshold entries produced")
	}
	for _, entry := range out.Thresholds {
		if entry.Violation {
			t.Fatalf("sub-floor noise flagged as violation: %+v", entry)
		}
	}
}

func TestWriteRegressionThresholdsRoundTrip(t *testing.T) {
	thresholds := RegressionThreshold{
		SchemaVersion: 1, GeneratedUTC: time.Now().UTC(),
		Thresholds: []ThresholdEntry{{Workload: "direct/smoke", Metric: "completion_mean_ms",
			Baseline: 10, Threshold: 1.05, Current: 12, Violation: true}},
	}
	path := filepath.Join(t.TempDir(), "regression-thresholds.json")
	if err := WriteRegressionThresholds(thresholds, path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded RegressionThreshold
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Thresholds) != 1 || !decoded.Thresholds[0].Violation {
		t.Fatalf("round trip mismatch: %+v", decoded)
	}
}

func TestHTMLReportContainsThresholdVerdicts(t *testing.T) {
	matrix := BuildQualificationMatrix(qualificationReport())
	comparative := GenerateComparativeAnalysis(qualificationReport().Results)
	thresholds := RegressionThreshold{Thresholds: []ThresholdEntry{
		{Workload: "direct/smoke", Metric: "completion_mean_ms", Baseline: 10, Threshold: 1.05, Current: 12, Violation: true},
		{Workload: "direct/smoke", Metric: "process_mallocs", Baseline: 64, Threshold: 1.05, Current: 65},
	}}
	html := GenerateHTMLReport(matrix, comparative, thresholds)
	for _, want := range []string{"VIOLATION", "PASS", "direct/smoke", "Qualification Matrix", "Comparative Analysis", "Regression Thresholds"} {
		if !strings.Contains(html, want) {
			t.Fatalf("HTML report missing %q", want)
		}
	}
	path := filepath.Join(t.TempDir(), "qualification-report.html")
	if err := WriteHTMLReport(matrix, comparative, thresholds, path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "VIOLATION") {
		t.Fatal("written HTML report missing verdict")
	}
}

func ptr(f float64) *float64 { return &f }
