package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/maistr0/maistr0/internal/benchrun"
)

func main() {
	configPath := flag.String("config", "", "benchmark JSON configuration (required)")
	outputPath := flag.String("output", "", "new JSON results file (required; mode 0600)")
	qualify := flag.Bool("qualify", false, "emit hardware qualification artifacts (matrix, comparative, thresholds, HTML) next to the output")
	baselinePath := flag.String("baseline", "", "prior JSON results file to evaluate regression thresholds against (requires -qualify)")
	flag.Parse()
	if err := run(*configPath, *outputPath, *qualify, *baselinePath); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// runQualification writes the qualification artifacts described in
// docs/hardware-qualification-programme.md from a completed run report.
// A violating threshold entry fails qualification: violations are reported,
// never hidden.
func runQualification(report benchrun.Report, samples []benchrun.HardwareSample, baselinePath, outputPath string) error {
	dir := filepath.Dir(outputPath)
	if err := benchrun.WriteHardwareSamples(samples, filepath.Join(dir, "hardware-samples.json")); err != nil {
		return err
	}
	matrix := benchrun.BuildQualificationMatrix(report)
	if err := benchrun.WriteQualificationReport(matrix, filepath.Join(dir, "qualification-matrix.json")); err != nil {
		return err
	}
	comparative := benchrun.GenerateComparativeAnalysis(report.Results)
	if err := benchrun.WriteComparativeReport(comparative, filepath.Join(dir, "comparative-analysis.json")); err != nil {
		return err
	}
	var thresholds benchrun.RegressionThreshold
	if baselinePath != "" {
		baseline, err := readBenchmarkReport(baselinePath)
		if err != nil {
			return err
		}
		thresholds = benchrun.EvaluateRegressionThresholds(baseline, report, benchrun.DefaultThresholdPolicy())
		if err := benchrun.WriteRegressionThresholds(thresholds, filepath.Join(dir, "regression-thresholds.json")); err != nil {
			return err
		}
		for _, entry := range thresholds.Thresholds {
			if entry.Violation {
				return fmt.Errorf("regression threshold violated: %s %s baseline %.2f current %.2f",
					entry.Workload, entry.Metric, entry.Baseline, entry.Current)
			}
		}
	}
	if err := benchrun.WriteHTMLReport(matrix, comparative, thresholds, filepath.Join(dir, "qualification-report.html")); err != nil {
		return err
	}
	return nil
}

func readBenchmarkReport(path string) (benchrun.Report, error) {
	input, err := os.Open(path)
	if err != nil {
		return benchrun.Report{}, fmt.Errorf("open baseline report: %w", err)
	}
	defer func() { _ = input.Close() }()
	limited := &io.LimitedReader{R: input, N: (16 << 20) + 1}
	var report benchrun.Report
	if err := json.NewDecoder(limited).Decode(&report); err != nil {
		return benchrun.Report{}, fmt.Errorf("decode baseline report: %w", err)
	}
	if limited.N == 0 {
		return benchrun.Report{}, errors.New("baseline report exceeds 16 MiB")
	}
	return report, nil
}

func run(configPath, outputPath string, qualified bool, baselinePath string) error {
	if configPath == "" || outputPath == "" {
		return errors.New("-config and -output are required")
	}
	if baselinePath != "" && !qualified {
		return errors.New("-baseline requires -qualify")
	}
	input, err := os.Open(configPath)
	if err != nil {
		return fmt.Errorf("open benchmark configuration: %w", err)
	}
	limited := &io.LimitedReader{R: input, N: (1 << 20) + 1}
	decoder := json.NewDecoder(limited)
	decoder.DisallowUnknownFields()
	var cfg benchrun.Config
	decodeErr := decoder.Decode(&cfg)
	var extra any
	if decodeErr == nil && decoder.Decode(&extra) != io.EOF {
		decodeErr = errors.New("configuration must contain one JSON object")
	}
	if limited.N == 0 {
		decodeErr = errors.New("configuration exceeds 1 MiB")
	}
	if err := errors.Join(decodeErr, input.Close()); err != nil {
		return fmt.Errorf("read benchmark configuration: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	for i := range cfg.Targets {
		if name := cfg.Targets[i].BearerTokenEnv; name != "" {
			token, ok := os.LookupEnv(name)
			if !ok || token == "" {
				return fmt.Errorf("target %d bearer-token environment variable is empty or unset", i)
			}
			cfg.Targets[i].Token = token
		}
	}
	output, err := os.OpenFile(outputPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create benchmark report: %w", err)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var sampler *benchrun.HardwareSampler
	if qualified {
		sampler = benchrun.NewHardwareSampler(time.Second)
		sampler.Start()
		defer sampler.Stop()
	}
	report, runErr := benchrun.Run(ctx, client, cfg)
	writeErr := json.NewEncoder(output).Encode(report)
	if err := errors.Join(runErr, writeErr, output.Close()); err != nil {
		return fmt.Errorf("benchmark failed: %w", err)
	}
	var samples []benchrun.HardwareSample
	if sampler != nil {
		samples = sampler.Samples()
	}
	if qualified {
		if err := runQualification(report, samples, baselinePath, outputPath); err != nil {
			return err
		}
	}
	for _, result := range report.Results {
		if result.Errors > 0 {
			return errors.New("benchmark recorded failed requests; inspect the report")
		}
	}
	return nil
}
