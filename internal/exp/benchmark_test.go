package exp_test

import (
	"bytes"
	"encoding/csv"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/akshatrathore1/CraConTest/internal/candidate"
	"github.com/akshatrathore1/CraConTest/internal/exp"
	"github.com/akshatrathore1/CraConTest/internal/faults"
	"github.com/akshatrathore1/CraConTest/internal/graph"
	"github.com/akshatrathore1/CraConTest/internal/oracle"
	"github.com/akshatrathore1/CraConTest/internal/trace"
)

func TestPublishedBenchmarkSource(t *testing.T) {
	root := repoRoot(t)
	report, err := os.ReadFile(filepath.Join(root, "docs", "benchmark-report.md"))
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile("(?m)^\\*\\*Git Commit:\\*\\* `([0-9a-f]{12})`[ \\t]*\\r?$").FindSubmatch(report)
	if match == nil {
		t.Fatal("benchmark report does not identify a clean generating revision")
	}
	for _, name := range []string{"benchmark_summary.csv", "benchmark_per_seed.csv"} {
		data, err := os.ReadFile(filepath.Join(root, "results", name))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil || len(rows) < 2 {
			t.Fatalf("%s: expected a nonempty CSV: %v", name, err)
		}
		col := slices.Index(rows[0], "git_commit")
		if col < 0 {
			t.Fatalf("%s: missing git_commit", name)
		}
		for i, row := range rows[1:] {
			if row[col] != string(match[1]) {
				t.Fatalf("%s:%d: source %q differs from report %q", name, i+2, row[col], match[1])
			}
		}
	}
}

func TestCalculateAUCNorm(t *testing.T) {
	// Case 1: All bugs found at budget 1 in a universe of 100
	pointsEarly := []exp.Point{
		{Budget: 0, Failures: 0, DistinctBugs: 0},
		{Budget: 1, Failures: 10, DistinctBugs: 5},
		{Budget: 100, Failures: 10, DistinctBugs: 5},
	}
	aucEarly := exp.CalculateAUCNorm(pointsEarly, 100, 10, false)
	// Trapezoid: (0+10)/2 * 1 + 10 * 99 = 5 + 990 = 995. Normalized: 995 / 1000 = 0.995
	if aucEarly < 0.99 || aucEarly > 1.0 {
		t.Errorf("expected early discovery AUC near 0.995, got %f", aucEarly)
	}

	// Case 2: Bugs found only at budget 100
	pointsLate := []exp.Point{
		{Budget: 0, Failures: 0, DistinctBugs: 0},
		{Budget: 99, Failures: 0, DistinctBugs: 0},
		{Budget: 100, Failures: 10, DistinctBugs: 5},
	}
	aucLate := exp.CalculateAUCNorm(pointsLate, 100, 10, false)
	// Trapezoid: (0+10)/2 * 1 = 5. Normalized: 5 / 1000 = 0.005
	if aucLate > 0.01 {
		t.Errorf("expected late discovery AUC near 0.005, got %f", aucLate)
	}

	// Case 3: Empty or zero targets
	if aucZero := exp.CalculateAUCNorm(nil, 100, 0, false); aucZero != 0.0 {
		t.Errorf("expected 0 AUC for 0 targets, got %f", aucZero)
	}
}

func TestCalculateBFull(t *testing.T) {
	c1 := candidate.Candidate{Event: 1, Percent: 0, Seed: 10}
	c2 := candidate.Candidate{Event: 2, Percent: 0, Seed: 20}
	c3 := candidate.Candidate{Event: 3, Percent: 0, Seed: 30}
	c4 := candidate.Candidate{Event: 4, Percent: 0, Seed: 40}

	outcomes := []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassViolation, Signature: "v1:sigA"},
		{Candidate: c2, Class: oracle.ClassValid},
		{Candidate: c3, Class: oracle.ClassOpenError, Signature: "v1:open_error:sigB"},
		{Candidate: c4, Class: oracle.ClassValid},
	}

	// Ranking 1: [c1, c3, c2, c4] -> sigA at 1, sigB at 2 -> B_full = 2
	r1 := []candidate.Candidate{c1, c3, c2, c4}
	if b := exp.CalculateBFull(r1, outcomes); b != 2 {
		t.Errorf("expected B_full=2, got %d", b)
	}

	// Ranking 2: [c2, c4, c3, c1] -> sigB at 3, sigA at 4 -> B_full = 4
	r2 := []candidate.Candidate{c2, c4, c3, c1}
	if b := exp.CalculateBFull(r2, outcomes); b != 4 {
		t.Errorf("expected B_full=4, got %d", b)
	}

	// Outcomes with zero bug signatures
	validOutcomes := []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassValid},
		{Candidate: c2, Class: oracle.ClassValid},
	}
	if b := exp.CalculateBFull([]candidate.Candidate{c1, c2}, validOutcomes); b != 0 {
		t.Errorf("expected B_full=0 when no bugs, got %d", b)
	}
}

func TestCalculateK1(t *testing.T) {
	c1 := candidate.Candidate{Event: 1, Percent: 0, Seed: 10}
	c2 := candidate.Candidate{Event: 2, Percent: 0, Seed: 20}
	c3 := candidate.Candidate{Event: 3, Percent: 0, Seed: 30}

	outcomes := []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassValid},
		{Candidate: c2, Class: oracle.ClassOpenError, Signature: "v1:open_error:manifest_corrupt"},
		{Candidate: c3, Class: oracle.ClassViolation, Signature: "v1:viol1"},
	}

	ranking := []candidate.Candidate{c1, c2, c3}

	// K1 failure (any non-valid): first failure is c2 at index 2
	if k1 := exp.CalculateK1(ranking, outcomes, false); k1 != 2 {
		t.Errorf("expected k1 failure=2, got %d", k1)
	}

	// K1 violation (only ClassViolation): first violation is c3 at index 3
	if k1 := exp.CalculateK1(ranking, outcomes, true); k1 != 3 {
		t.Errorf("expected k1 violation=3, got %d", k1)
	}
}

func TestSingleRun_MUT2_SparseFault_RHGOutperformsB0(t *testing.T) {
	cfg := exp.DefaultBenchmarkConfig()
	cfg.Workload.Seed = 42
	cfg.Workload.Operations = 100
	cfg.WorkloadSeeds = []uint64{42}
	cfg.FaultIDs = []string{faults.MUT2}
	cfg.B0PercentileCnt = 50

	res, err := exp.RunSingleSeedFault(42, faults.MUT2, cfg)
	if err != nil {
		t.Fatalf("RunSingleSeedFault failed: %v", err)
	}

	if res.TotalFailures == 0 {
		t.Fatalf("expected non-zero failures under MUT-2, got %d", res.TotalFailures)
	}

	b7Metrics := res.Strategies["b7"]
	t.Logf("MUT-2 seed 42: Universe=%d, Failures=%d, B0 K1 Failure Median=%.1f, RHG K1 Failure=%d",
		res.UniverseSize, res.TotalFailures, res.B0.K1FailureMedian, b7Metrics.K1Failure)

	// Verify RHG achieves k1 failure <= B0 median
	if b7Metrics.K1Failure > int(res.B0.K1FailureMedian) {
		t.Errorf("expected RHG k1 (%d) <= B0 median (%.1f)", b7Metrics.K1Failure, res.B0.K1FailureMedian)
	}
}

func TestBenchmarkRunner_FastMultiSeed(t *testing.T) {
	cfg := exp.DefaultBenchmarkConfig()
	cfg.WorkloadSeeds = []uint64{42, 100}
	cfg.FaultIDs = []string{faults.MUT1, faults.MUT2}
	cfg.Workload.Operations = 60
	cfg.Workload.FlushEvery = 20
	cfg.Workload.SyncEvery = 6
	cfg.B0PercentileCnt = 20
	cfg.TrackMUT0 = true

	res, err := exp.RunBenchmark(cfg, nil)
	if err != nil {
		t.Fatalf("RunBenchmark failed: %v", err)
	}

	if res.MUT0Violations != 0 {
		t.Errorf("MUT-0 produced %d false alarms, expected 0", res.MUT0Violations)
	}

	if len(res.FaultSummaries) != 2 {
		t.Fatalf("expected 2 fault summaries, got %d", len(res.FaultSummaries))
	}

	// Verify markdown report generation
	reportMD := exp.GenerateEmpiricalReportMarkdown(res)
	if len(reportMD) < 200 {
		t.Fatalf("generated markdown report suspiciously short (%d bytes)", len(reportMD))
	}

	tempDir := t.TempDir()
	outReport := filepath.Join(tempDir, "report_empirical.md")
	if err := exp.WriteEmpiricalReportToFile(res, outReport); err != nil {
		t.Fatalf("WriteEmpiricalReportToFile failed: %v", err)
	}

	outCSV := filepath.Join(tempDir, "summary.csv")
	if err := exp.WriteEmpiricalCSV(res, outCSV); err != nil {
		t.Fatalf("WriteEmpiricalCSV failed: %v", err)
	}

	if _, err := os.Stat(outReport); err != nil {
		t.Errorf("expected report file, stat failed: %v", err)
	}
	if _, err := os.Stat(outCSV); err != nil {
		t.Errorf("expected csv file, stat failed: %v", err)
	}
}

func TestBenchmarkCountsTimeoutsAndExistingControl(t *testing.T) {
	config := exp.DefaultBenchmarkConfig()
	config.WorkloadSeeds = []uint64{42}
	config.FaultIDs = []string{faults.MUT0}
	config.Workload.Operations = 1
	config.SafeOpenTimeout = time.Nanosecond
	config.B0PercentileCnt = 1
	result, err := exp.RunBenchmark(config, nil)
	if err != nil {
		t.Fatal(err)
	}
	run := result.FaultSummaries[faults.MUT0].Runs[0]
	if run.Strategies["dcg"].K1Failure == 0 {
		t.Fatal("test did not exercise a failing recovery")
	}
	if run.TotalFailures == 0 {
		t.Fatal("timeout failures were omitted from the run total")
	}
	if result.MUT0Violations != run.TotalFailures {
		t.Fatalf("MUT-0 control reports %d failures, want %d", result.MUT0Violations, run.TotalFailures)
	}
	if run.TheoreticalExpectation <= 0 {
		t.Fatal("theoretical discovery expectation omitted timeout failures")
	}
}

func TestGenerateEmpiricalReportMarkdown_B0PercentileSorted(t *testing.T) {
	// Provide runs with deliberately unsorted P10 and P90 values across seeds: [9.0, 1.0, 5.0]
	// The median of {1.0, 5.0, 9.0} is exactly 5.0.
	runs := []exp.SingleRunResult{
		{Seed: 1, B0: exp.B0Metrics{K1FailureP10: 9.0, K1FailureP90: 19.0}},
		{Seed: 2, B0: exp.B0Metrics{K1FailureP10: 1.0, K1FailureP90: 11.0}},
		{Seed: 3, B0: exp.B0Metrics{K1FailureP10: 5.0, K1FailureP90: 15.0}},
	}

	stratSummaries := make(map[string]exp.AggregatedStrategyStats)
	for _, code := range []string{"b0", "b7", "b6", "b4", "b5", "b1", "b2", "b3"} {
		stratSummaries[code] = exp.AggregatedStrategyStats{
			StrategyName:        code,
			K1FailureMedian:     5.0,
			K1FailureMean:       5.0,
			BFullMedian:         10.0,
			BFullMean:           10.0,
			AUCNormFailuresMean: 0.5,
			AUCNormBugsMean:     0.9,
			CurveMeanFailures:   make([]float64, 2),
			CurveMeanBugs:       make([]float64, 2),
		}
	}

	res := &exp.BenchmarkResult{
		Timestamp: "2026-10-25T00:00:00Z",
		Config: exp.BenchmarkConfig{
			WorkloadSeeds: []uint64{1, 2, 3},
		},
		FaultSummaries: map[string]exp.FaultModelSummary{
			faults.MUT1: {
				FaultID:           faults.MUT1,
				RunCount:          3,
				AvgUniverseSize:   100,
				AvgFailures:       10,
				AvgViolations:     10,
				AvgOpenErrors:     0,
				AvgDistinctBugs:   1,
				FaultDensityPct:   10.0,
				StrategySummaries: stratSummaries,
				Budgets:           []int{0, 1},
				Runs:              runs,
			},
		},
	}

	report := exp.GenerateEmpiricalReportMarkdown(res)

	// Since median of [9.0, 1.0, 5.0] is 5.0 and median of [19.0, 11.0, 15.0] is 15.0,
	// the formatted bracket must be [P10: 5.0, P90: 15.0].
	expectedBracket := "[P10: 5.0, P90: 15.0]"
	if !strings.Contains(report, expectedBracket) {
		t.Fatalf("expected report to contain %q, but got:\n%s", expectedBracket, report)
	}
}

func TestMultiSeed_CalculateS100(t *testing.T) {
	c1 := candidate.Candidate{Event: 1, Percent: 0, Seed: 10}
	c2 := candidate.Candidate{Event: 2, Percent: 0, Seed: 20}
	c3 := candidate.Candidate{Event: 3, Percent: 0, Seed: 30}
	c4 := candidate.Candidate{Event: 4, Percent: 0, Seed: 40}

	outcomes := []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassViolation},
		{Candidate: c2, Class: oracle.ClassValid},
		{Candidate: c3, Class: oracle.ClassOpenError},
		{Candidate: c4, Class: oracle.ClassViolation},
	}

	ranking := []candidate.Candidate{c1, c2, c3, c4}
	// Without view cuts, falls back to event IDs: event_1, event_3, event_4 -> 3 distinct states
	s100 := exp.CalculateS100(ranking, outcomes, nil)
	if s100 != 3 {
		t.Errorf("expected S100=3, got %d", s100)
	}

	bugs100 := exp.CalculateBugs100(ranking, []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassViolation, Signature: "v1:sigA"},
		{Candidate: c2, Class: oracle.ClassValid},
		{Candidate: c3, Class: oracle.ClassOpenError, Signature: "v1:sigB"},
		{Candidate: c4, Class: oracle.ClassViolation, Signature: "v1:sigA"},
	})
	if bugs100 != 2 {
		t.Errorf("expected Bugs100=2, got %d", bugs100)
	}

	// Verify CalculateBugs100 and CalculateBFull with unnormalized open_error and panic outcomes
	unnormOutcomes := []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassViolation, Signature: "v1:sigA"},
		{Candidate: c2, Class: oracle.ClassOpenError, Detail: "corrupt MANIFEST"}, // unnormalized empty sig
		{Candidate: c3, Class: oracle.ClassPanic, Detail: "fatal crash"},          // unnormalized empty sig
		{Candidate: c4, Class: oracle.ClassValid},
	}
	rUnnorm := []candidate.Candidate{c1, c2, c3, c4}
	if b := exp.CalculateBFull(rUnnorm, unnormOutcomes); b != 3 {
		t.Errorf("expected B_full=3 for unnormalized outcomes, got %d", b)
	}
	if b100 := exp.CalculateBugs100(rUnnorm, unnormOutcomes); b100 != 3 {
		t.Errorf("expected Bugs100=3 for unnormalized outcomes, got %d", b100)
	}
}

func TestMultiSeed_TheoreticalExpectation(t *testing.T) {
	// N = 99, m = 9 -> E[K1] = (99+1)/(9+1) = 100/10 = 10.0
	e := exp.CalculateTheoreticalExpectation(99, 9)
	if e != 10.0 {
		t.Errorf("expected theoretical expectation 10.0, got %f", e)
	}

	// m = 0 -> 0.0
	if e0 := exp.CalculateTheoreticalExpectation(100, 0); e0 != 0.0 {
		t.Errorf("expected 0.0 for m=0, got %f", e0)
	}
}

func TestMultiSeed_StudentTCI95(t *testing.T) {
	vals := []float64{10, 12, 14, 16, 18}
	mean, low, high := exp.StudentTCI95(vals)
	if mean != 14.0 {
		t.Errorf("expected mean 14.0, got %f", mean)
	}
	if low >= mean || high <= mean {
		t.Errorf("expected valid CI range [low < mean < high], got [%f, %f, %f]", low, mean, high)
	}
}

func TestMultiSeed_BootstrapMedianCI95(t *testing.T) {
	vals := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	med, low, high := exp.BootstrapMedianCI95(vals, 1000, 42)
	if med != 5.5 {
		t.Errorf("expected median 5.5, got %f", med)
	}
	if low > med || high < med {
		t.Errorf("expected low <= med <= high, got [%f, %f, %f]", low, med, high)
	}
}

func TestMultiSeed_CSV_And_Report_Generation(t *testing.T) {
	tmpDir := t.TempDir()
	csvPath := filepath.Join(tmpDir, "benchmark_summary.csv")
	reportPath := filepath.Join(tmpDir, "benchmark-report.md")

	res := &exp.BenchmarkResult{
		Timestamp: "2026-10-25T00:00:00Z",
		GoVersion: "go1.27.3",
		Config: exp.BenchmarkConfig{
			WorkloadSeeds: []uint64{42},
		},
		FaultSummaries: map[string]exp.FaultModelSummary{
			faults.MUT5: {
				FaultID:         faults.MUT5,
				RunCount:        1,
				AvgUniverseSize: 100,
				AvgFailures:     2,
				FaultDensityPct: 2.0,
				StrategySummaries: map[string]exp.AggregatedStrategyStats{
					"dcg": {
						StrategyName:             "Durability-Contract Guided (DCG)",
						K1FailureMedian:          2.0,
						K1FailureMedianCI95Lower: 2.0,
						K1FailureMedianCI95Upper: 2.0,
						K1FailureMean:            2.0,
						K1FailureMeanCI95Lower:   2.0,
						K1FailureMeanCI95Upper:   2.0,
						S100Median:               2.0,
						S100Mean:                 2.0,
					},
					"r2": {
						StrategyName:             "State-Representative Random (R2)",
						K1FailureMedian:          11.0,
						K1FailureMedianCI95Lower: 8.0,
						K1FailureMedianCI95Upper: 15.0,
						K1FailureMean:            14.0,
						K1FailureMeanCI95Lower:   11.0,
						K1FailureMeanCI95Upper:   17.0,
						S100Median:               2.0,
						S100Mean:                 2.0,
					},
					"b0": {
						StrategyName:    "Uniform Random (B0)",
						K1FailureMedian: 20.0,
						K1FailureMean:   25.0,
						S100Median:      1.0,
						S100Mean:        1.2,
					},
				},
			},
		},
	}

	if err := exp.WriteMultiSeedCSV(res, csvPath); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	data, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read csv: %v", err)
	}
	if !strings.Contains(string(data), "MUT-5") || !strings.Contains(string(data), "DCG") {
		t.Errorf("csv missing expected contents: %s", string(data))
	}

	if err := exp.WriteMultiSeedReportToFile(res, reportPath); err != nil {
		t.Fatalf("write report: %v", err)
	}

	reportData, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read report: %v", err)
	}
	if !strings.Contains(string(reportData), "DCG achieves lower cost-to-first-failure than R2") {
		t.Errorf("report missing expected observed comparison: %s", string(reportData))
	}
	if strings.Contains(string(reportData), "faster fault discovery") || strings.Contains(string(reportData), "Statistical Population") {
		t.Errorf("report contains an unsupported speed or population claim: %s", string(reportData))
	}
	for _, generatedReport := range []string{string(reportData), exp.GenerateEmpiricalReportMarkdown(res)} {
		if !strings.Contains(generatedReport, "Go runtime: go1.27.3") {
			t.Error("report does not identify the evaluated Go runtime")
		}
	}
}

func TestWriteMultiSeedPerSeedCSV(t *testing.T) {
	tmpDir := t.TempDir()
	csvPath := filepath.Join(tmpDir, "benchmark_per_seed.csv")

	res := &exp.BenchmarkResult{
		Timestamp: "2026-11-01T00:00:00Z",
		GitCommit: "34728d40930c",
		Config: exp.BenchmarkConfig{
			WorkloadSeeds: []uint64{42, 100},
			FaultIDs:      []string{faults.MUT1},
		},
		FaultSummaries: map[string]exp.FaultModelSummary{
			faults.MUT1: {
				FaultID:         faults.MUT1,
				RunCount:        2,
				AvgUniverseSize: 120,
				AvgFailures:     5,
				FaultDensityPct: 4.17,
				Runs: []exp.SingleRunResult{
					{
						Seed:          42,
						FaultID:       faults.MUT1,
						UniverseSize:  120,
						TotalFailures: 5,
						B0: exp.B0Metrics{
							K1FailureMean:   21.5,
							K1FailureMedian: 20.0,
							S25Mean:         3.5,
							S25Median:       3.0,
							S100Mean:        5.5,
							S100Median:      5.0,
							BFullMean:       26.5,
							BFullMedian:     25.0,
							AUCNormFailures: 0.4500,
							AUCNormBugs:     0.6500,
							K1SingleSeed:    18,
							S25SingleSeed:   2,
						},
						Strategies: map[string]exp.StrategyMetrics{
							"dcg": {
								StrategyName:    "Durability-Contract Guided (DCG)",
								K1FailureFloat:  1.0,
								S25Float:        5.0,
								S100Float:       5.0,
								BFullFloat:      10.0,
								AUCNormFailures: 0.9500,
								AUCNormBugs:     0.9800,
								K1SingleSeed:    1,
								S25SingleSeed:   5,
							},
							"r2": {
								StrategyName:    "State-Representative Random (R2)",
								K1FailureFloat:  12.0,
								S25Float:        3.5,
								S100Float:       5.0,
								BFullFloat:      15.0,
								AUCNormFailures: 0.7500,
								AUCNormBugs:     0.8200,
								K1SingleSeed:    10,
								S25SingleSeed:   3,
							},
						},
					},
					{
						Seed:          100,
						FaultID:       faults.MUT1,
						UniverseSize:  120,
						TotalFailures: 6,
						B0: exp.B0Metrics{
							K1FailureMean:   20.5,
							K1FailureMedian: 19.0,
							S25Mean:         3.5,
							S25Median:       3.0,
							S100Mean:        6.5,
							S100Median:      6.0,
							BFullMean:       25.5,
							BFullMedian:     24.0,
							AUCNormFailures: 0.4600,
							AUCNormBugs:     0.6600,
							K1SingleSeed:    17,
							S25SingleSeed:   3,
						},
						Strategies: map[string]exp.StrategyMetrics{
							"dcg": {
								StrategyName:    "Durability-Contract Guided (DCG)",
								K1FailureFloat:  1.0,
								S25Float:        6.0,
								S100Float:       6.0,
								BFullFloat:      9.0,
								AUCNormFailures: 0.9600,
								AUCNormBugs:     0.9900,
								K1SingleSeed:    1,
								S25SingleSeed:   6,
							},
							"r2": {
								StrategyName:    "State-Representative Random (R2)",
								K1FailureFloat:  11.0,
								S25Float:        4.0,
								S100Float:       6.0,
								BFullFloat:      14.0,
								AUCNormFailures: 0.7700,
								AUCNormBugs:     0.8400,
								K1SingleSeed:    9,
								S25SingleSeed:   4,
							},
						},
					},
				},
			},
		},
	}

	if err := exp.WriteMultiSeedPerSeedCSV(res, csvPath); err != nil {
		t.Fatalf("WriteMultiSeedPerSeedCSV failed: %v", err)
	}

	f, err := os.Open(csvPath)
	if err != nil {
		t.Fatalf("open csv failed: %v", err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	records, err := r.ReadAll()
	if err != nil {
		t.Fatalf("read all csv failed: %v", err)
	}

	if len(records) < 2 {
		t.Fatalf("expected header + rows, got %d records", len(records))
	}

	expectedHeader := []string{
		"fault_id", "seed", "universe_size", "total_failures", "fault_density_pct",
		"strategy_code", "strategy", "k1_single", "s25_single",
		"k1_failure_mean", "s25_mean", "s100_mean", "b_full_mean",
		"auc_norm_failures", "auc_norm_bugs", "git_commit",
	}

	if len(records[0]) != len(expectedHeader) {
		t.Fatalf("header length mismatch: expected %d, got %d", len(expectedHeader), len(records[0]))
	}

	for i, col := range expectedHeader {
		if records[0][i] != col {
			t.Errorf("header col %d: expected %q, got %q", i, col, records[0][i])
		}
	}

	// Verify row data: 2 runs * 3 strategies (dcg, r2, b0) = 6 rows
	if len(records) != 7 {
		t.Errorf("expected 7 records (1 header + 6 data rows), got %d", len(records))
	}

	// Check sample row values
	foundDCG := false
	foundB0 := false
	for _, row := range records[1:] {
		if row[0] == faults.MUT1 && row[1] == "42" && row[5] == "dcg" {
			foundDCG = true
			if row[7] != "1" { // k1_single
				t.Errorf("expected k1_single 1 for dcg, got %s", row[7])
			}
			if row[8] != "5" { // s25_single
				t.Errorf("expected s25_single 5 for dcg, got %s", row[8])
			}
			if row[15] != "34728d40930c" { // git_commit
				t.Errorf("expected git_commit 34728d40930c, got %s", row[15])
			}
		}
		if row[0] == faults.MUT1 && row[1] == "42" && row[5] == "b0" {
			foundB0 = true
			if row[9] != "21.50" || row[10] != "3.50" || row[11] != "5.50" || row[12] != "26.50" {
				t.Errorf("B0 mean columns contain medians or another estimand: %v", row[9:13])
			}
		}
	}
	if !foundDCG {
		t.Errorf("expected row for MUT-1, seed 42, dcg not found")
	}
	if !foundB0 {
		t.Errorf("expected row for MUT-1, seed 42, b0 not found")
	}
}

func TestMixShuffleSeedDistributionAndCollisionResistance(t *testing.T) {
	seen := make(map[uint64]bool)
	const numSeeds = 50
	const numIters = 100
	for s := uint64(0); s < numSeeds; s++ {
		for i := 0; i < numIters; i++ {
			mixed := exp.MixShuffleSeed(s, 0xb0, i)
			if seen[mixed] {
				t.Fatalf("collision detected for seed %d, iter %d: %x", s, i, mixed)
			}
			seen[mixed] = true
		}
	}
	// Verify different domain separators produce distinct streams for the same base seed
	streamA := exp.MixShuffleSeed(42, 0x1, 0)
	streamB := exp.MixShuffleSeed(42, 0x2, 0)
	if streamA == streamB {
		t.Fatalf("expected distinct seeds for different domains: %x vs %x", streamA, streamB)
	}
}

func TestCalculateSBudgetWithRealGraphViewAndCheckedMetrics(t *testing.T) {
	events := []trace.Event{
		{ID: 1, Kind: trace.KindCreate, File: "db/000001.log", Cat: "pebble-wal", Handle: 1},
		{ID: 2, Kind: trace.KindOpBegin, Op: 1, OpKind: "set"},
		{ID: 3, Kind: trace.KindWrite, File: "db/000001.log", Handle: 1, Data: []byte("a"), Len: 1},
		{ID: 4, Kind: trace.KindOpEnd, Op: 1, OpKind: "set"},
		{ID: 5, Kind: trace.KindSync, File: "db/000001.log", Handle: 1},
	}
	view, err := graph.Build(events)
	if err != nil {
		t.Fatalf("graph.Build: %v", err)
	}
	c1 := candidate.Candidate{Event: 1, Percent: 0, Seed: 1}
	c2 := candidate.Candidate{Event: 2, Percent: 0, Seed: 2}
	c3 := candidate.Candidate{Event: 3, Percent: 0, Seed: 3}
	c4 := candidate.Candidate{Event: 4, Percent: 0, Seed: 4}
	// Force shared StateKey between c1 and c2 to confirm View-based deduplication.
	feat1 := view.Cuts[c1.Event]
	feat1.StateKey = "SHARED_STATE"
	view.Cuts[c1.Event] = feat1
	feat2 := view.Cuts[c2.Event]
	feat2.StateKey = "SHARED_STATE"
	view.Cuts[c2.Event] = feat2
	feat3 := view.Cuts[c3.Event]
	feat3.StateKey = "OTHER_STATE"
	view.Cuts[c3.Event] = feat3

	outcomes := []oracle.Outcome{
		{Candidate: c1, Class: oracle.ClassViolation, Rule: "prefix", Signature: "v1:a"},
		{Candidate: c2, Class: oracle.ClassViolation, Rule: "prefix", Signature: "v1:a"},
		{Candidate: c3, Class: oracle.ClassOpenError, Detail: "corrupt MANIFEST"},
		{Candidate: c4, Class: oracle.ClassValid},
	}
	ranking := []candidate.Candidate{c1, c2, c3, c4}

	// Shared StateKey deduplicates c1 and c2 into 1 failing state, plus c3 => 2 distinct failing states.
	if s25 := exp.CalculateS25(ranking, outcomes, view); s25 != 2 {
		t.Fatalf("CalculateS25 with real View = %d, want 2", s25)
	}
	// Negative budget safely returns 0 instead of panicking.
	if sb := exp.CalculateSBudget(ranking, outcomes, view, -5); sb != 0 {
		t.Fatalf("CalculateSBudget negative budget = %d, want 0", sb)
	}

	// Checked metric variants validate outcomes (ClassOracleError), permutations (duplicates/incomplete), and negative budget.
	if _, err := exp.CalculateSBudgetChecked(ranking, outcomes, view, -1); err == nil {
		t.Error("CalculateSBudgetChecked negative budget should fail")
	}
	if _, err := exp.CalculateSBudgetChecked([]candidate.Candidate{c1, c1, c3, c4}, outcomes, view, 25); err == nil {
		t.Error("CalculateSBudgetChecked duplicate candidate should fail")
	}
	badOutcomes := append([]oracle.Outcome(nil), outcomes...)
	badOutcomes[3] = oracle.Outcome{Candidate: c4, Class: oracle.ClassOracleError, Rule: "err", Detail: "fail"}
	if _, err := exp.CalculateK1Checked(ranking, badOutcomes, false); err == nil {
		t.Error("CalculateK1Checked ClassOracleError should fail")
	}
	if _, err := exp.CalculateBFullChecked(ranking, badOutcomes); err == nil {
		t.Error("CalculateBFullChecked ClassOracleError should fail")
	}
	if _, err := exp.CalculateBugs100Checked([]candidate.Candidate{c1}, outcomes); err == nil {
		t.Error("CalculateBugs100Checked incomplete ranking should fail")
	}
}

func TestRunSingleSeedAndBenchmarkMultiFaultAndValidation(t *testing.T) {
	// Verify MUT-8 alias (MUT-ROCKS-10460) and custom CompactAt & Workload.Dir.
	cfg := exp.DefaultMultiSeedBenchmarkConfig()
	cfg.WorkloadSeeds = []uint64{42}
	cfg.Workload.Operations = 40
	cfg.Workload.FlushEvery = 15
	cfg.Workload.SyncEvery = 5
	cfg.Workload.CompactAt = 25
	cfg.Workload.Dir = "customdb"
	cfg.B0PercentileCnt = 5
	cfg.TrackMUT0 = false
	cfg.FaultIDs = []string{faults.MutRocks10460, faults.MUT5, faults.MUT9}
	cfg.WALDropK = 2
	cfg.DirDropK = 2

	res, err := exp.RunBenchmark(cfg, nil)
	if err != nil {
		t.Fatalf("RunBenchmark multi-fault custom Dir failed: %v", err)
	}
	if res.MUT0Runs != 0 || res.PebbleVersion == "" {
		t.Fatalf("unexpected MUT0Runs=%d or empty PebbleVersion=%q", res.MUT0Runs, res.PebbleVersion)
	}
	if len(res.FaultSummaries) != 3 {
		t.Fatalf("expected 3 fault summaries, got %d", len(res.FaultSummaries))
	}
	if m, ok := res.FaultSummaries[faults.MutRocks10460]; !ok || len(m.Runs) != 1 || m.Runs[0].UniverseSize == 0 {
		t.Fatalf("unexpected MUT-ROCKS-10460 summary: %+v", m)
	}

	// Negative budget & MUT-8 CompactAt > Operations must fail validation cleanly.
	badBudgetCfg := cfg
	badBudgetCfg.Budgets = []int{-1, 5}
	if _, err := exp.RunSingleSeedFault(42, faults.MUT1, badBudgetCfg); err == nil {
		t.Error("expected RunSingleSeedFault negative budget error")
	}

	badCompactCfg := cfg
	badCompactCfg.Workload.Operations = 20
	badCompactCfg.Workload.CompactAt = 50
	if _, err := exp.RunSingleSeedFault(42, faults.MutRocks10460, badCompactCfg); err == nil {
		t.Error("expected MUT-8 CompactAt > Operations error")
	}

	// Duplicate seeds, duplicate canonical faults, duplicate policies fail upfront in RunBenchmark.
	dupSeedCfg := exp.DefaultMultiSeedBenchmarkConfig()
	dupSeedCfg.WorkloadSeeds = []uint64{42, 42}
	dupSeedCfg.FaultIDs = []string{faults.MUT1}
	if _, err := exp.RunBenchmark(dupSeedCfg, nil); err == nil {
		t.Error("expected RunBenchmark duplicate seed error")
	}

	dupFaultCfg := exp.DefaultMultiSeedBenchmarkConfig()
	dupFaultCfg.WorkloadSeeds = []uint64{42}
	dupFaultCfg.FaultIDs = []string{faults.MUT5, faults.MutWalK}
	if _, err := exp.RunBenchmark(dupFaultCfg, nil); err == nil {
		t.Error("expected RunBenchmark duplicate canonical fault error")
	}

	dupPolCfg := exp.DefaultMultiSeedBenchmarkConfig()
	dupPolCfg.WorkloadSeeds = []uint64{42}
	dupPolCfg.FaultIDs = []string{faults.MUT1}
	dupPolCfg.Policies = []int{0, 0}
	if _, err := exp.RunBenchmark(dupPolCfg, nil); err == nil {
		t.Error("expected RunBenchmark duplicate policy error")
	}
}

func TestReportsAndCSVsCoverExtraFaultsCustomStrategiesAndNilGuards(t *testing.T) {
	if err := exp.WriteMultiSeedCSV(nil, filepath.Join(t.TempDir(), "s.csv")); err == nil {
		t.Error("expected error on nil result in WriteMultiSeedCSV")
	}
	if err := exp.WriteMultiSeedPerSeedCSV(nil, filepath.Join(t.TempDir(), "p.csv")); err == nil {
		t.Error("expected error on nil result in WriteMultiSeedPerSeedCSV")
	}
	if err := exp.WriteMultiSeedReportToFile(nil, filepath.Join(t.TempDir(), "r.md")); err == nil {
		t.Error("expected error on nil result in WriteMultiSeedReportToFile")
	}
	if err := exp.WriteEmpiricalCSV(nil, filepath.Join(t.TempDir(), "es.csv")); err == nil {
		t.Error("expected error on nil result in WriteEmpiricalCSV")
	}
	if err := exp.WriteEmpiricalReportToFile(nil, filepath.Join(t.TempDir(), "er.md")); err == nil {
		t.Error("expected error on nil result in WriteEmpiricalReportToFile")
	}

	// Custom extra fault + extra strategy + TrackMUT0 disabled + integer fallback in WriteMultiSeedPerSeedCSV.
	customRes := &exp.BenchmarkResult{
		Timestamp: "2026-11-01T00:00:00Z",
		Config: exp.BenchmarkConfig{
			WorkloadSeeds: []uint64{42},
			FaultIDs:      []string{faults.MUT6, faults.MUT8, "MUT-X1_k2"},
			Policies:      []int{0, 50, 100},
			TrackMUT0:     false,
			WALDropK:      2,
			DirDropK:      3,
		},
		MUT0Runs: 0,
		FaultSummaries: map[string]exp.FaultModelSummary{
			faults.MUT6: {
				FaultID:         faults.MUT6,
				RunCount:        1,
				ActiveSeeds:     1,
				TotalSeeds:      1,
				AvgUniverseSize: 80,
				AvgFailures:     2,
				AvgPanics:       1,
				AvgHangs:        1,
				StrategySummaries: map[string]exp.AggregatedStrategyStats{
					"dcg":    {StrategyName: "DCG", K1FailureMedian: 1, K1FailureMean: 1},
					"custom": {StrategyName: "Custom Strat", K1FailureMedian: 3, K1FailureMean: 3},
				},
				Runs: []exp.SingleRunResult{
					{
						Seed:          42,
						FaultID:       faults.MUT6,
						UniverseSize:  80,
						TotalFailures: 2,
						TotalPanics:   1,
						TotalHangs:    1,
						Strategies: map[string]exp.StrategyMetrics{
							"dcg": {StrategyName: "DCG", K1Failure: 1, S25: 2, S100: 2, BFull: 4},
						},
					},
				},
			},
			"MUT-X1_k2": {
				FaultID:         "MUT-X1_k2",
				RunCount:        1,
				ActiveSeeds:     1,
				TotalSeeds:      1,
				AvgUniverseSize: 80,
				AvgFailures:     1,
				StrategySummaries: map[string]exp.AggregatedStrategyStats{
					"custom": {StrategyName: "Custom Strat", K1FailureMedian: 2, K1FailureMean: 2},
				},
			},
		},
	}

	mdEmp := exp.GenerateEmpiricalReportMarkdown(customRes)
	if !strings.Contains(mdEmp, "not evaluated") || !strings.Contains(mdEmp, "### 3.1") || !strings.Contains(mdEmp, "### 3.2") {
		t.Errorf("empirical report missing MUT0 not evaluated or sequential headings:\n%s", mdEmp)
	}
	if !strings.Contains(mdEmp, "panics: 1.0, hangs: 1.0") {
		t.Errorf("empirical report missing panics/hangs breakdown:\n%s", mdEmp)
	}

	tmpDir := t.TempDir()
	empCSV := filepath.Join(tmpDir, "emp.csv")
	if err := exp.WriteEmpiricalCSV(customRes, empCSV); err != nil {
		t.Fatalf("WriteEmpiricalCSV: %v", err)
	}
	empData, _ := os.ReadFile(empCSV)
	if !strings.Contains(string(empData), "MUT-X1_k2") || !strings.Contains(string(empData), "Custom Strat") {
		t.Errorf("WriteEmpiricalCSV omitted extra fault/strategy:\n%s", string(empData))
	}

	msCSV := filepath.Join(tmpDir, "ms.csv")
	if err := exp.WriteMultiSeedCSV(customRes, msCSV); err != nil {
		t.Fatalf("WriteMultiSeedCSV: %v", err)
	}
	msData, _ := os.ReadFile(msCSV)
	if !strings.Contains(string(msData), "Custom Strat") || !strings.Contains(string(msData), "MUT-X1_k2") {
		t.Errorf("WriteMultiSeedCSV omitted custom strategy or extra fault:\n%s", string(msData))
	}

	psCSV := filepath.Join(tmpDir, "ps.csv")
	if err := exp.WriteMultiSeedPerSeedCSV(customRes, psCSV); err != nil {
		t.Fatalf("WriteMultiSeedPerSeedCSV: %v", err)
	}
	psData, _ := os.ReadFile(psCSV)
	// dcg had integer fields only (no Float fields): must fall back to 1.00, 2.00, 2.00, 4.00!
	if !strings.Contains(string(psData), ",1.00,2.00,2.00,4.00,") {
		t.Errorf("WriteMultiSeedPerSeedCSV did not fall back to integer fields:\n%s", string(psData))
	}
}
