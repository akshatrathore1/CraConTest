# CraConTest

**CraConTest** is an impact-aware, graph-guided crash-consistency testing framework for persistent key-value storage engines, evaluated on [CockroachDB's Pebble](https://github.com/cockroachdb/pebble).

---

## Overview

Testing storage engines for crash consistency typically requires exploring huge state spaces. Every filesystem mutation, flush, or write-ahead log (WAL) entry represents a potential crash cutoff, compounded by partial retention of unsynced dirty data across files. Exhaustive exploration grows quickly with workload size, and uniform random selection may spend its budget on redundant crash states. CraConTest measures whether a ranking informed by persistence dependencies and durability contracts outperforms random under the same testing budget.

CraConTest treats crash-consistency testing as an explicit resource-bounded search problem. By capturing low-level Virtual File System (VFS) operations alongside storage engine semantic markers, CraConTest constructs a **persistence dependency graph** and extracts **POSIX durability-contract features**. It prioritizes candidate crash points based on structural contract violations, reachable uncommitted hazards, and persistence-state equivalence classes.

### Key Contributions & Capabilities

1. **Non-Invasive VFS Interception & Attribution (`vfsrec`):**
   - Intercepts and records all filesystem mutations, flushes, syncs (`Sync` and `SyncData`), and namespace lineage without modifying storage engine internals.
   - Correlates client-level transaction boundaries with physical persistence events.

2. **Persistence Dependency Graph & Durability-Contract Features (`graph`):**
   - Constructs a causal persistence DAG capturing file lifecycle (creation, deletion, replacements, hard links), intra-file sequential dependencies, and cross-file causal ordering via engine markers.
   - Computes exact topological reachability bitsets and groups cutoffs by dirty spans and pending namespace entries (`StateKey`). The key omits durable bytes and client history: equal keys need not imply equal disk images or oracle results. Creating-event IDs can also distinguish identical images.
   - Extracts POSIX durability-contract features (`features.go`): primary durability-contract flags are computed in a single causal forward pass, while secondary tie-breakers (`BarrierProximity` / `NextBarrier` and `ReverseRiskHorizon` / `Desc`) use offline whole-trace lookahead over the recorded trace (still strictly isolated from oracle outcomes and fault metadata), tracking unpersisted WAL writes after client acknowledgment (`AckSyncMissing`), uncommitted SSTable data or directory entries referenced by committed `MANIFEST` edits (`committedInManifest` / `DanglingTableCount`), unsynced parent directory entries across `Create`, `ReuseForWrite`, `Rename`, `Link`, and `MkdirAll` (`UnsyncedDirectoryRename`), and unpersisted `MANIFEST` writes.

3. **Ranking Strategies & Baselines (`strategy`):**
   - **B0 (Uniform Random):** Seeded uniform random selection across the candidate universe.
   - **B1–B3 (Position Heuristics):** FIFO (`B1`), LIFO (`B2`), and deterministic Stride (`B3`).
   - **B4 (Combined Topological Reachability):** Greedy multi-term score (`Desc + CrossFile + Semantic + Novelty`) over downstream graph reachability.
   - **B5 (State-Representative):** First candidate per distinct `(StateKey, Retention)` equivalence class in trace order.
   - **B6 (Sync-Boundary):** Prioritizes cutoffs immediately preceding a `Sync`, `SyncData`, or `Rename`.
   - **R1 (0%-Retention-First Random):** Partitions the universe by retention policy, randomly sampling 0%-retention candidates before 100%-retention candidates.
   - **R2 (State-Representative Random):** Partitions 0%-retention candidates into canonical `StateKey` equivalence classes, selecting boundary-adjacent representatives within each `StateKey` class using graph features (`BeforeBoundary`, `BarrierProximity`, and canonical order `candidate.Less`) before shuffling classes, and tests redundant cutoffs afterward.
   - **RHG / B7 (Risk-Horizon Guided):** Ranks 0%-retention state representatives by uncommitted hazard reachability, barrier proximity, and semantic tier.
   - **DCG / B8 and DCG-FlagOnly:** Both select 0%-retention representatives using contract tier, continuous score and boundary/risk features. DCG-FlagOnly shuffles the selected representatives within flagged and unflagged tiers. The comparison tests ordering after shared scored selection, not binary flags alone.
   - **DCG-PR (Partial-Retention Prior):** A post-hoc variant that promotes selected intermediate-retention representatives with at least two unsynced directory entries. Median first-failure position was 1.00 on each of 12 testable in-contract settings, 2.00 on the manifest-rotation workload, and 246.00 on the checkpoint-enabled workload. The last metric includes primary database failures.

4. **Strict Ground-Truth Crash Oracle (`oracle`):**
   - Evaluates recovered database states against an append-only mutation history ledger (`history`).
   - Verifies durably committed operations, atomic batch commit atomicity, and prefix consistency.
   - Detects data loss, torn updates, resurrected keys, corruptions, and recovery panics or hangs.

5. **High-Throughput Replay & Evaluation Pipeline (`exp`):**
   - Replays crash states onto memory-backed crashable filesystems; cost per candidate depends on trace length and recovery work.
   - Supports offline multi-strategy evaluation from cached outcomes without redundant execution.
   - Includes an automated multi-seed benchmark runner for evaluating ranking strategies across diverse fault models and workload distributions.

---

## Architecture

The testing workflow is organized into four decoupled phases:

```
Workload Spec ──> [ 1. RECORD ] ──> Trace & Mutation Ledger
                                           │
                                     [ 2. PLAN ] ──> Dependency Graph & Candidate Rankings
                                           │
                                   [ 3. EXPLORE ] ──> Replay, Recovery & Oracle Check
                                           │
                                   [ 4. EVALUATE ] ──> Discovery Curves & Performance Metrics
```

See [docs/architecture.md](docs/architecture.md) for full architectural details.

---

## Directory Structure

```
.
├── cmd/cracontest/          # Command-line interface (record, plan, explore, evaluate, benchmark)
├── analysis/                # Statistical comparison scripts and dependencies
│   ├── paired_stats.py      # Paired per-seed exact sign, Wilcoxon signed-rank, and bootstrap CI analysis
│   ├── test_paired_stats.py # Unit and integration tests for paired_stats.py
│   └── requirements.txt     # Python dependency pin (scipy, with numpy resolved transitively)
├── docs/                    # Technical documentation and guides
│   ├── architecture.md      # System architecture and data flow
│   ├── crash-model.md       # Crash model, durability barriers, and invariants
│   ├── vfs-design.md        # VFS interception and recording specification
│   ├── reproduce.md         # Step-by-step reproduction runbook
│   ├── report.md            # Technical report and experimental evaluation
│   └── benchmark-report.md  # Multi-seed benchmark empirical report
├── experiments/configs/     # Experiment configurations (main.json, smoke.json)
├── internal/
│   ├── candidate/           # Crash candidate universe and serialization
│   ├── exp/                 # Exploration runner, offline evaluator, and benchmark runner
│   ├── faults/              # Durability fault and barrier suite (MUT-0..9, holdouts MUT-X1..X6, BARRIER-5825, BARRIER-CKPT)
│   ├── graph/               # Persistence DAG, state view, and durability-contract features
│   ├── history/             # Mutation history tracking
│   ├── oracle/              # Crash consistency validation oracle
│   ├── recovery/            # Crash recovery harness and integrity verification
│   ├── replay/              # VFS trace replay engine
│   ├── strategy/            # Ranking strategies (B0–B6, R1, R2, RHG, DCG, DCG-FlagOnly, DCG-PR)
│   ├── trace/               # Event schema and wire validation
│   ├── vfsrec/              # Recording VFS filesystem wrapper
│   └── workload/            # Seeded YCSB-style workload drivers
├── paper/                   # Reserved for publication materials
├── results/                 # Experiment outputs, benchmark CSV, discovery curves, and plots
│   ├── benchmark_summary.csv          # Aggregated 32-seed benchmark metrics
│   ├── benchmark_per_seed.csv         # Unaggregated per-seed discovery metrics
│   ├── holdout_summary.csv            # Aggregated holdout fault metrics (MUT-X1..X6)
│   ├── holdout_per_seed.csv           # Per-seed holdout metrics
│   ├── casestudy_pebble5825_summary.csv # Pebble #5825 A/B benchmark summary
│   ├── casestudy_pebble5825_per_seed.csv
│   ├── casestudy_checkpoint_summary.csv # Checkpoint directory-race benchmark summary
│   ├── casestudy_checkpoint_per_seed.csv
│   ├── casestudy_ingest_summary.csv     # Direct (non-flushable) Ingest 32-seed A/B benchmark summary
│   ├── casestudy_ingest_per_seed.csv
│   ├── workload_diversity_summary.csv # 5-preset workload diversity summary (16 seeds)
│   ├── workload_diversity_per_seed.csv
│   ├── scaling_mut5_summary.csv       # MUT-5 universe-scaling summary (120..1200 ops)
│   ├── scaling_mut5_per_seed.csv      # Per-seed scaling metrics
│   ├── null_control_multishape.csv    # 108-run multi-shape null-control verification
│   └── subsystem_discovery.csv        # Pebble subsystem empirical discovery (Workloads A, B, C)
└── .github/workflows/       # Continuous integration workflow
```

---

## Quickstart

### Prerequisites

- Go 1.27+ (`go.mod` specifies Go 1.27.5).
- Python 3.12+ (for statistical analysis in `analysis/paired_stats.py`; pinned to `scipy==1.18.1` in `analysis/requirements.txt`, resolving `numpy` transitively, verified on CPython 3.12 and 3.15).
- OS: Linux (Ubuntu/ext4) or Windows (NTFS). On Windows, build and test with `$env:CGO_ENABLED="0"`.

### Building the CLI

```bash
# Linux / macOS
go build -o cracontest ./cmd/cracontest
```

```powershell
# Windows PowerShell
$env:CGO_ENABLED="0"; go build -o cracontest.exe ./cmd/cracontest
```

### Running the End-to-End Smoke Test

Run the full lifecycle on the seeded 100-operation smoke workload (about half a second):

```bash
# Record the workload with injected WAL sync suppression (MUT-1)
./cracontest record -spec experiments/configs/smoke.json -out /tmp/smoke_mut1 -fault MUT-1

# Build the dependency graph, the candidate universe and one ranking per strategy
./cracontest plan -run /tmp/smoke_mut1

# Replay, crash, recover and check every candidate once
./cracontest explore -run /tmp/smoke_mut1

# Evaluate discovery curves from the stored outcome table
./cracontest evaluate -run /tmp/smoke_mut1
```

On Windows PowerShell:

```powershell
.\cracontest.exe record -spec experiments\configs\smoke.json -out $env:TEMP\smoke_mut1 -fault MUT-1
.\cracontest.exe plan -run $env:TEMP\smoke_mut1
.\cracontest.exe explore -run $env:TEMP\smoke_mut1
.\cracontest.exe evaluate -run $env:TEMP\smoke_mut1
```

The curves are written to `/tmp/smoke_mut1/curves.csv` (or `$env:TEMP\smoke_mut1\curves.csv` on Windows). The main 1,000-operation
experiment uses `experiments/configs/main.json`; see [docs/reproduce.md](docs/reproduce.md).

### Running the Multi-Seed Benchmark

Run the full 32-seed in-sample benchmark across `MUT-1` through `MUT-9` (with `MUT-0` null-control verification), writing outputs to a scratch directory so tracked reference artifacts in `docs/` and `results/` are preserved:

```bash
./cracontest benchmark -report /tmp/benchmark-report.md -csv /tmp/benchmark_summary.csv -per-seed-csv /tmp/benchmark_per_seed.csv
```

```powershell
# Windows PowerShell
.\cracontest.exe benchmark -report $env:TEMP\benchmark-report.md -csv $env:TEMP\benchmark_summary.csv -per-seed-csv $env:TEMP\benchmark_per_seed.csv
```

Run the paired statistical comparison across the committed per-seed results:

```bash
python3 analysis/paired_stats.py results/benchmark_per_seed.csv "Seeded Benchmark Faults (32 seeds)" MUT-1 MUT-2 MUT-3 MUT-4 MUT-5 MUT-6 MUT-8 MUT-9
```

```powershell
# Windows PowerShell
python analysis/paired_stats.py results/benchmark_per_seed.csv "Seeded Benchmark Faults (32 seeds)" MUT-1 MUT-2 MUT-3 MUT-4 MUT-5 MUT-6 MUT-8 MUT-9
```

---

## Experimental Findings

The single-seed Stage 1 tables use historical oracle outcomes reproducible at `b636fef`. The multi-seed Stage 2 tables on Pebble v2.1.7 use source `v1.1.3-evaluation-freeze` (`0c79236b1982`). The [runbook](docs/reproduce.md) distinguishes replay from offline evaluation; the [technical report](docs/report.md) and [in-sample benchmark report](docs/benchmark-report.md) give the results.

### 1. Oracle Soundness (MUT-0)

Across all 2,150 candidates of the archived 1,000-operation Stage 1 main run (`results/main_mut0/`, `go1.27.3`, `linux/amd64`) and all 302 candidates of the archived 100-operation smoke run (`results/smoke_mut0/`, `go1.27.1`, `windows/amd64`)—where fresh trace re-recording varies slightly across Go/Pebble builds (e.g., fresh `MUT-0` smoke records ~295 events / 284 candidates, all valid, and fresh `MUT-1` smoke records ~284 events / 262 candidates with 174 valid and 88 violations vs. archived `smoke_mut1` 305 events / 280 candidates / 88 violations) because Stage 1 is an archived-trace offline evaluation—as well as the 32-seed in-memory `MUT-0` null control (`10,920` evaluated crash states, `0` failures), no failures were observed on unfaulted runs (`MUT-0`) at 0%/100% retention. The 108-run multi-shape null control (`results/null_control_multishape.csv`, 12 shapes x 9 seeds) likewise produced no failures over `57,050` evaluated crash states. These are descriptive results for the evaluated non-ingest workloads and endpoint policies, not a population-level false-alarm guarantee; `db.Ingest` and 50% partial retention expose additional mechanisms discussed below.

### 2. Why Naive Topological Reachability (B4) Underperforms Random on Dense Faults (MUT-1 to MUT-4)

On dense faults where every barrier of a class is suppressed (28%–50% failure density), Stage 1 archived 1,000-op runs (`results/main_mut1..4/positions.csv`) show archived single-seed `B0` first failure is `1` on all four runs (across 1,000 random shuffles in `random_x1000`, the four medians are `2, 1, 2, 3`; e.g., `main_mut4` has median 3, P10 1, P90 7), whereas naive topological reachability (`B4`, `combined`) requires `13–61` crashes (`55, 13, 39, 61`). In the Stage 2 32-seed 120-op benchmark (`results/benchmark_summary.csv`, `MUT-1..MUT-4`), `B0` (`Uniform Random`) median $k_1$ is `2.00–3.00` (`2.00, 2.00, 2.00, 3.00`), while `B4` (`combined`) median $k_1$ is `13.00–123.00` (`51.00, 13.00, 37.00, 123.00`). In the stored MUT-1 trace, `B4` spends its initial budget before the first synchronous client write is acknowledged (event 57 of 2,427 in `main_mut1`), where rollback to the initial state is legal. Our root-cause analysis identified two structural reasons for this counterintuitive behavior:
1. **Downstream reachability bias:** Early vertices on long dependency paths can reach many later mutations; reachability is not necessarily monotone across the trace. In the stored MUT-1 run the combined score favored early cutoffs.
2. **Pre-acknowledgment cutoffs:** On `main_mut1`, the first 50 B4 picks preceded the first synchronous acknowledgment at event 57 of 2,427. None of those picks failed; rollback was permitted at those cutoffs.

### 3. State-Equivalence Sampling (R2) vs. Durability-Contract Priors (DCG) Across Dense and Sparse Faults (32-Seed Benchmark, MUT-0 to MUT-9)

To evaluate ranking strategies across both dense and sparse failure distributions, we ran a 32-seed Stage 2 benchmark (`results/benchmark_per_seed.csv`, `MUT-1..MUT-9`, 288 unique `(fault_id, seed)` pairs), evaluating `95,848` crash states (`MUT-7` is an Options Dir Sync control that fires—suppressing 2 directory syncs on `db` at the trace level—with 0 observed failures, excluded from paired statistical tests; `MUT-0` is evaluated separately in the `10,920`-state in-memory null control). Candidate universes are identical across all ranking strategies within each `(seed, fault)` execution, but universe sizes vary across fault models because `faults.FS` drops specific sync barriers prior to VFS trace recording. `R2` (`State-Representative Random`) is CraConTest's internal `StateKey` equivalence-class baseline—not a re-implementation of Pathfinder's full C++/LLVM syscall-function subgraph isomorphism and DPOR model checker—so comparisons against `R2` measure an intra-framework difference. DCG's indicators inspect the same missing barriers targeted by the synthetic sync-omission faults; $k_1 = 1.00$ on those faults therefore reflects by-construction alignment plus `StateKey` deduplication, and should not be interpreted as fault-class-independent prediction.

#### Table 1: Cost-to-First-Failure ($k_1$ Mean [95% CI])

The authoritative accounting-corrected table is in [the technical report](docs/report.md#83-32-seed-benchmark-summary-tables) and is generated from [the summary CSV](results/benchmark_summary.csv). The active source freeze is `0c79236b1982` (`v1.1.3-evaluation-freeze`, updating the prior `v1.1.2-evaluation-freeze` baseline `f9202dfca579`).

#### Table 2: Failing feature classes within 25 and 100 candidate tests

The [technical report](docs/report.md) and [benchmark report](docs/benchmark-report.md) count distinct failing `(StateKey, retention)` classes in the first 25 or 100 picks. Neither budget is an exhaustive sweep of a larger universe.

#### Analysis

1. **POSIX Durability-Contract Priors Across Inode Data and Parent-Directory Entries:**
   Under the project's VFS model, syncing dirty file data does not persist a newly created directory entry. CraConTest tracks both using dirty spans and directory-scoped syncs. The exported MUT-9 setting ($k=1$) has 41.4% failure density. Directory-entry tracking was added after inspecting MUT-9; this is not a previously unseen mechanism.

2. **Ordering after representative selection:** DCG and DCG-FlagOnly share scored representative selection. Similar discovery positions show that changing the subsequent ordering often made little difference on these settings. The comparison does not separate the effects of flags, continuous scores and representative selection.

3. **Budget matters:** On MUT-1, DCG and R2 each reach 28.00 failing feature classes on average within 100 picks, versus 17.66 for B0. On MUT-8, B0's median first-failure position is **5.00** and its mean is **6.49**. These are candidate counts, not wall-clock speedups; see the [per-strategy table](docs/benchmark-report.md) and [summary CSV](results/benchmark_summary.csv).

### 4. Parameterized & Stochastic Fault Generalization (MUT-X1..X5) and Out-of-Contract Control (MUT-X6)

The parameterized $k$-index (`MUT-X1..X3`), stochastic probability-$p$ (`MUT-X4..X5`), and out-of-contract silent write-loss (`MUT-X6`) families were reevaluated without retuning at `v1.1.3-evaluation-freeze` (`0c79236b1982`, updating `v1.1.2-evaluation-freeze`, `f9202dfca579`). Across 12 analyzed in-contract settings (excluding `MUT-X2_k4` and `MUT-X2_k5`: all 32 seeds emit exactly 4 `MANIFEST` syncs, so `MUT-X2_k4` fires by dropping the 4th sync with 0 failures while `MUT-X2_k5` never fires and is identical to `MUT-0`), DCG records `246/1/48` wins/losses/ties versus R2 on single-draw (`k1_single`, Holm-adjusted one-sided sign test $p\le0.006$, `alternative='greater'`; the single loss is on stochastic `MUT-X4_p04`) and `295/0/0` on expected-rank (`k1_failure_mean`). `MUT-X6` remains a non-significant negative control (`21/38/4` on `k1_single`, Holm-adjusted one-sided $p=1.0$).

`v1.0-dcg-pr-freeze` (`67bbe7d`) records the original chronology after calibration on #5825. Commit `3c492bd` changed ranking and feature code before `v1.1.2-evaluation-freeze` (`f9202dfca579`). The `v1.1.3-evaluation-freeze` (`0c79236b1982`) Stage 2 measurements reevaluate known settings:
1. **Evaluation 1 (checkpoint-enabled workload, §5.2):** Any failure in 32 seeds per arm (`MUT-0` vs. `BARRIER-CKPT`).
2. **Evaluation 2 (Cross-Channel Ordering — Direct (non-flushable) `db.Ingest` Cross-Channel Commit-Order Hole, §5.3)**: Evaluated across 32 seeds (`MUT-0` vs. pre-ingest WAL synchronization `BARRIER-INGEST`).
3. **Evaluation 3 (Multi-Distribution Workload Suite, §8)**: 5 workload presets evaluated across 16 seeds and 4 fault models.

The revised campaign evaluates settings already known from the earlier studies; it is not a newly blind holdout. The silent-write-loss control includes regressions versus R2 and B0, so its non-significant paired tests do not establish equivalence. Together with the by-construction sync-omission results, these observations limit the claim to the evaluated contract-visible mechanisms.

### 5. Storage Engine Case Studies (Pebble #5825, Checkpoint Directory Race & Direct (non-flushable) Ingest)

The workloads exercise manifest rotation, checkpoint creation and direct ingestion on Pebble v2.1.7. Failure counts and first-failure positions apply to the measured workload; they are not counts by upstream issue.

1. **Pebble #5825 (Manifest Rotation / Multi-Entry Directory Race) & `BARRIER-5825`:**
   - The `#5825` workload forces frequent manifest rotation via `MaxManifestFileSize = 1` (rotating once per memtable flush), whereas under Pebble's default 128 MB manifest threshold rotation is rare and 0%-first ordering remains appropriate for non-rotating workloads. With forced rotation enabled, `MUT-0` had 58 `open_error:not_exist` failures across 25 of 32 baseline seeds under 50% partial retention; 19 of those 58 failures occur during initial database creation (`MANIFEST-000001`, before client op 1), so these workload-level counts include initialization and are not restricted to rotations after client operations begin.
   - The `BARRIER-5825` intervention adds a parent-directory sync before marker creation; no failures are observed across the 32 evaluated seeds.
   - `DCG-PR` (calibrated post-hoc on `#5825`, in-sample) promotes candidates with coexisting unsynced directory entries (`UnsyncedDirEntryCount >= 2`), discovering a failure at median/mean $k_1=2.00/12.40$ versus DCG `203.00/243.84` and accounting-corrected B0 `156.50/192.72`. Those `2.00/12.40` (and `101.5`-fold median ratio) headline figures include creation-window failures; excluding the 19 creation-window failures moves `DCG-PR` median/mean from `2.00/12.40` to `3.50/3.77` and `DCG` from `203.00/243.84` to `265.00/289.05` (preserving the ranking).

2. **Checkpoint-enabled workload & `BARRIER-CKPT`:**
   - Across the **whole workload**, the baseline had 53 failures on 31 of 32 seeds; the barrier arm had none. The barrier covers both primary and checkpoint directories. Thirteen baseline seeds first fail in FIFO order before the first client operation (during initialization); on three it is the only failure. These counts do not establish checkpoint-specific discovery or transfer.
   - For the first failure anywhere in the workload, results are mixed across both co-equal estimands: on `k1_failure_mean`—the current primary estimand (adopted in commit `597afe6` after correcting B0 mean-vs-median aggregation in `v1.1.2`/`f9202df`; prior to `597afe6`, `analysis/paired_stats.py` used single-draw `k1_single` as primary)—DCG-PR/R2 has 19/12/0 wins/losses/ties (one-sided sign $p=0.141$, non-significant; Wilcoxon $p=1.08\times 10^{-3}$), and co-equally on single-draw `k1_single` DCG-PR/R2 has 23/8/0 (one-sided sign $p=0.00534$). DCG-PR's distribution is bimodal (15 seeds at pick $\le 3$, 16 seeds at picks 246–337, none in between), yielding median/mean $k_1=246.00/156.90$ versus DCG 289.00/259.65, R2 261.00/271.70, B0 204.00/233.98, and `sync-boundary (B6)` 74.00/95.48 (`B6` outperforms `DCG-PR` on both median and mean).

3. **Direct (non-flushable) `db.Ingest` Cross-Channel Prefix Hole & `BARRIER-INGEST`:**
   - When external SSTables do not overlap active memtables, Pebble bypasses the WAL (`asFlushable = false`, installing SSTables directly into L0 or lower levels such as L6), allocating sequence number $s_2 > s_1$ and committing via `MANIFEST` sync (`vs.manifestFile.Sync()`) while earlier un-synced WAL writes at $s_1$ remain unpersisted. Upon a 0%-retention crash, $s_2$ survives via `MANIFEST` while $s_1 < s_2$ is discarded from the unsynced WAL. Under endpoint (`0%/100%`) retention, **22 of 32 seeds** exhibit prefix violations (276 total failures; `casestudy_ingest_test.go` detects non-flushable ingestion without inspecting destination level, 66 of 276 violations across 7 seeds preceded any L0-specific direct placement, and 4 of the 10 zero-failure seeds `3, 5, 8, 26` still had direct placements—non-failure depends on whether an unsynced `NoSync` WAL write precedes a direct ingest before the next WAL sync).
   - Neither Pebble's nor RocksDB's documented contract guarantees WAL flushing for non-overlapping direct ingest of unsynced `NoSync` writes, and under a per-operation synced-only durability oracle (which permits individual unacknowledged NoSync writes to be lost independently), dropping $s_1$ while retaining $s_2$ is permissible. Direct (non-flushable) `db.Ingest` is a **cross-channel ordering divergence under a global prefix oracle (not a Pebble durability bug under Pebble's synced-only contract)**.
   - The `BARRIER-INGEST` intervention (`db.LogData(nil, pebble.Sync)`) flushes the active WAL before MANIFEST version edit; no prefix violations are observed across the 32 evaluated seeds ($S_{25}=0.00, S_{100}=0.00$).
   - DCG/DCG-PR median/mean $k_1$ is 1.00/2.18, R2 is 22.00/27.00, and corrected B0 is 23.50/34.32. The one-sided paired DCG/R2 comparison (`DCG` and `DCG-PR` are identical under 0%/100% retention) is `22/0/0` (one-sided sign $p=2.38\times 10^{-7}$, exact DP Wilcoxon $p=2.38\times 10^{-7}$ on both `k1_single` and `k1_failure_mean`).

### 6. Candidate Universe Scaling (MUT-5, 120..1200 ops) & Multi-Shape Null Control (108 Runs)

Across four evaluated workload sizes (`MUT-5`, 120–1,200 operations per seed), candidate universes grow from approximately 338 to 2,958 states while `DCG` retains median and mean $k_1 = 1.00$; measured planning time at 1,200 ops averages 12.2 ms (max 18.0 ms). The baseline discovery positions increase over this range. The 108-run multi-shape null control (`results/null_control_multishape.csv`, 12 shapes x 9 seeds) produces no observed failures over `57,050` evaluated crash states, but its fixed workloads and dependent candidates do not support an independent-trial population bound.

### 7. Pebble Subsystem Audit & Empirical Crash-Consistency Evaluation (MUT-0)

To examine selected Pebble v2.1.7 subsystems that perform multi-file and directory-marker mutations under unfaulted conditions (`MUT-0`), we conducted a targeted source audit and empirical discovery campaign across ingestion, format ratcheting, and checkpoints:

1. **Source-Level Audit of Pebble v2.1.7 (`github.com/cockroachdb/pebble/v2`):**
   - **External SSTable Ingestion (`ingest.go`):** In `ingest.go:1490`, `d.objProvider.Sync()` unconditionally syncs `dataDir` prior to sequence number allocation and branching. Direct (non-flushable) ingest commits via MANIFEST sync (`vs.manifestFile.Sync()` at `version_set.go:649`) without WAL writes. Flushable ingest commits via synchronous WAL fsync (`commit.directWrite(b)` at `commit.go:289` / `ingest.go:1367`) without MANIFEST writes.
   - **Live Format-Major-Version Ratcheting (`format_major_version.go`):** `RatchetFormatMajorVersion` (`format_major_version.go:436–480`) calls `finalizeFormatVersUpgrade` (`line 486`), which transitions `marker.format-version` via `atomicfs.Marker.Move` (`line 500`). Zero MANIFEST edits are logged; directory sync occurs synchronously inside `Move`.
   - **AtomicFS Marker Dynamics (`vfs/atomicfs/marker.go`):** `Move` executes `Create(new)` -> `f.Close()` -> `Remove(old)` -> `dirFD.Sync()`. Under this project's partial-retention model (`deterministicPartialClone`), which defines a sorted entry-and-4KB-block Bernoulli partial-retention model (whose marginal retention rates are checked in `TestDeterministicPartialCloneStatisticalFidelity`) rather than calling Pebble's `MemFS.CrashClone`, `oldMarker` is retained 100% of the time, and `newMarker` 50% of the time; `LocateMarker` deterministically selects the latest valid iteration index.
   - **Checkpoint Subsystem Durability (`checkpoint.go`):** Performs atomic marker `Move` calls (which sync the directory internally) at lines 287 (OPTIONS and format marker) and 596 (SSTable hard links, MANIFEST, and manifest marker), and an explicit `dir.Sync()` at line 448 (WAL files). The partial-retention experiments evaluate intermediate states before these barriers complete.

2. **Workload Drivers & CLI Flags:**
   - Extended `internal/workload/workload.go` with `IngestEvery` (staged SSTable ingestion with disjoint key ranges) and `RatchetAt` (live format ratcheting). Exposed flags `-ingest-every` and `-ratchet-at` on CLI `record` and `benchmark`.
   - Ingested mutations are recorded with `Mutating: true` and `Sync: true` in the append-only history ledger, verified by the prefix oracle.

3. **Systematic Unfaulted Discovery Results (`results/subsystem_discovery.csv`):**
   - Dedicated discovery test `TestSubsystemDiscovery` evaluated Workload A (IngestEvery: 25), Workload B (RatchetAt: 50), and Workload C (Combined Stress: IngestEvery: 30, RatchetAt: 40, CheckpointAt: 60, MaxManifestFileSize: 1) across seeds `42, 100, 777` under `MUT-0` at retention policies `[0, 50, 100]` (5,424 candidate states).
   - **0 `durably_committed` rule diagnoses** and **0 engine recovery panics** across all 5,424 evaluated states (excluding the 21 `open_error` states from key-value checks; `durably_committed` is an exclusive oracle diagnostic rule—`prefix` takes precedence when a later `NoSync` key survives alongside a lost synced key).
   - **Workload A (External SSTable Ingestion):** 0 `durably_committed` rule diagnoses and 3 partial-retention open errors (0 on Seed 42, 2 on Seed 100, 1 on Seed 777). 40 prefix violations across seeds 42 (15) and 777 (25) reveal a cross-channel commit-order hole on direct (non-flushable) ingest: when `db.Ingest` takes the non-overlapping shortcut (`asFlushable = false`), Pebble allocates sequence number $s_2 > s_1$ (`ingest.go:1703`) and syncs `MANIFEST` (`version_set.go:649`) without syncing the active `.log` WAL containing preceding `NoSync` writes at sequence number $s_1 < s_2$. Upon a 0%-retention crash, $s_2$ survives via `MANIFEST` while $s_1$ is lost from the unsynced `WAL`, creating a cross-channel sequence hole (whereas overlapping flushable ingest syncs the shared WAL at `commit.go:289` and preserves strict prefix order).
   - **Workload B (Live Format Ratcheting):** 0 data-loss violations and 0 panics across all policies; 3 open errors under 50% retention (0 on Seed 42, 2 on Seed 100, 1 on Seed 777) occurring exclusively during initial database creation prior to operation 1 (creating `"db/MANIFEST-000001"` and `"db/marker.manifest.000001"` prior to initial directory sync); `RatchetFormatMajorVersion` at operation 50 causes 0 open errors and 0 violations.
   - **Workload C (Combined Lifecycle Stress):** Partial-retention open errors (15 total: 5 on Seed 42, 7 on Seed 100, 3 on Seed 777): 3 during initial database creation of `MANIFEST-000001` before client op 1 (2 on Seed 100, 1 on Seed 777) and 12 during mid-workload manifest rotation and checkpointing (5 on Seed 42, 5 on Seed 100, 2 on Seed 777) prior to directory sync; zero errors under 0% and 100% retention.
   - **Verdict:** Across all 5,424 candidate states in Workloads A, B, and C under `MUT-0`, Pebble v2.1.7 exhibits **0 `durably_committed` rule diagnoses and 0 recovery panics**. Simultaneously, the audit exposed two distinct behaviors under `MUT-0`: (1) an **input-dependent cross-channel `prefix` ordering divergence** during non-overlapping Direct (non-flushable) `db.Ingest` (`40` prefix violations in Workload A, analyzed across 32 seeds in §5.3), and (2) **50%-retention intra-operation directory races (`open_error`)** when a crash occurs inside the multi-entry window between `MANIFEST-*`/`.sst` creation and `dirFD.Sync()` (21 total open errors: 9 during initial DB creation before op 1 and 12 during mid-workload rotation/checkpointing).

### 8. Multi-Distribution Workload Diversity Suite

The diversity benchmark uses five workload presets. With `-preset` and no explicit key count, `record` and `benchmark` use the preset defaults below. Set `-key-count` to override them; `record` also respects a key count explicitly supplied in its spec.
1. `ycsb-a`: 50% update (`set`), 50% point read (`get`) over 8 hot keys (`keyCount = 8`) with periodic sync/flush.
2. `ycsb-b`: 75% point read (`get`), 25% update (`set`, 3 reads per write operation via `i%4 == 3`, adapted from YCSB-B for 25-operation traces so multiple sync cycles occur per run) over 12 keys (`keyCount = 12`) with periodic sync/flush.
3. `ycsb-f`: 50% standalone point read (`get`, even steps) and 50% read-modify-write two-key atomic batch transaction (odd steps: reading 2 keys via `Get` and updating 2 distinct keys atomically via `Batch`) over 8 keys (`keyCount = 8`) with periodic sync/flush.
4. `overwrite-heavy`: 100% overwrite (`set`) across 4 hot keys (`keyCount = 4`), driving deep per-key version chains and frequent memtable flush pressure.
5. `delete-heavy`: Equal 1/3 cycling (`i%3`) of point `set`, point `delete`, and `range_delete` (`DeleteRange`) over 8 keys (`keyCount = 8`) with periodic checkpoints (`checkpointAt = 10`).

Evaluated across 16 seeds (`seed = 1..16`, 25 ops) and 4 fault models (`MUT-0`, `MUT-1`, `MUT-5`, `MUT-9`) across 5 ranking strategies (`results/workload_diversity_summary.csv`):
- **Null Control Integrity:** Unfaulted `MUT-0` produces strictly **0 false alarms** across all 16 seeds for all 5 presets.
- **Sparse-Fault Candidate Cost:** Corrected mean $k_1$ for DCG/R2/B0 is 1.00/8.49/39.71 on `ycsb-f/MUT-5`, 1.00/9.40/22.99 on `overwrite-heavy/MUT-5`, and 1.00/8.27/27.11 on `ycsb-a/MUT-5`. These are candidate-count comparisons, not wall-clock speedups.
- **Delete-Heavy Dynamics:** DCG/R2/B0 mean $k_1$ is 3.00/2.37/6.82 on `MUT-1`, 20.54/35.59/57.16 on `MUT-5`, and 1.00/4.44/10.88 on `MUT-9` (note the 0.01 rounding difference on `delete-heavy/MUT-9` `R2`: `4.44` in the summary CSV vs. `4.45` in `paired_stats.py`, matching [the technical report](docs/report.md#144-key-insights--generalization-summary)). The MUT-1 R2 regression is retained; DCG's $S_{25}=16.19$ exceeds R2/B0 10.27/3.53.
- **Early-Budget Discovery ($S_{25}$):** Across 14 failing settings (`ycsb-b/MUT-5` has 0 failures across all 16 seeds and is untestable), DCG has lower mean $k_1$ than corrected B0 on 14 and R2 on 13, with one **16/16 seed-level loss** on `delete-heavy/MUT-1` (`0/16/0` vs. `R2`, mean $k_1 = 3.00$ vs. `2.37`, reverse one-sided sign $p = 1.53\times 10^{-5}$). DCG $S_{25}$ is at least R2 on all 14 (9 strict improvements and 5 ties). Because these traces use 25 operations, $B=25$ approaches full state-representative coverage for several presets.

---

## Testing & CI

Run the full test suite and code linters:

```bash
# Linux / macOS
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

```powershell
# Windows PowerShell
$env:CGO_ENABLED="0"; go vet ./...; go test -count=1 ./...
```

Continuous integration runs automatically on GitHub Actions (`.github/workflows/ci.yml`).

---

## License

This project is licensed under the Apache 2.0 License.
