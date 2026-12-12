# CraConTest Technical Report: Dependency-Guided Crash Testing on Pebble

**Date:** November 2026
**Subject:** Experimental evaluation of persistence-dependency-guided crash-point ranking on CockroachDB's Pebble key-value storage engine (v2.1.7).

---

## 1. Summary

Crash-consistency testing must choose which crash states to examine: every filesystem
event is a possible crash point, and each point has several possible post-crash states
depending on which unsynced data survives. CraConTest records one execution, rebuilds any
crash state from that recording, and evaluates whether rankings derived from persistence
dependencies and POSIX durability contracts find consistency failures with fewer crash
injections than random selection or simpler baselines.

Because `DCG`'s 0%-retention contract indicators (`AckSyncMissing`, `DanglingTableCount`—covering both unpersisted tables referenced by a committed manifest and uncommitted manifest edits via `manifestDirtyUncommitted`—`UnsyncedDirectoryRename`, and closed dirty log tracking via `HasClosedDirtyLog` / `DirtyLogBytes`) inspect the same missing `Sync`/`SyncData` barriers targeted by the synthetic sync-omission faults, the frequent $k_1 = 1.00$ observations reflect substantial by-construction alignment between the ranking features and injected faults, combined with `StateKey` equivalence deduplication. This alignment is an evaluation limitation, not evidence of fault-class-independent prediction or a guarantee of first-candidate discovery; stochastic `MUT-X4_p04` has corrected mean $k_1 = 1.33$. `ContractFeatures` in `internal/graph/features.go` defines these indicators alongside the partial-retention indicator `UnsyncedDirEntryCount`.

On the manifest-rotation and checkpoint-enabled workloads, 0%-first DCG took more candidate tests than uniform random to find the first failure: DCG/B0 medians were **203.00/156.50** and **289.00/204.00**, respectively. The post-hoc partial-retention prior had medians **2.00** and **246.00**. These are workload-wide first failures; the checkpoint-enabled result does not isolate the checkpoint subsystem. Furthermore, the `#5825` workload forces frequent manifest rotation via `MaxManifestFileSize = 1` (rotating once per memtable flush), whereas under Pebble's default 128 MB manifest threshold rotation is rare and 0%-first ordering remains appropriate for non-rotating workloads; 19 of the 58 `#5825` `MUT-0` `open_error:not_exist` failures occur during initial database creation (`MANIFEST-000001`, before client op 1), and excluding those creation-window failures moves `DCG-PR` median/mean from `2.00/12.40` to `3.50/3.77` and `DCG` from `203.00/243.84` to `265.00/289.05` (preserving the ranking while clarifying that the `2.00/12.40` and `101.5`-fold headline ratios include creation-window failures).

Furthermore, **no failures were observed on `MUT-0` in the evaluated non-ingest workloads under endpoint (`0%/100%`) retention**: the 1,000-op TestGateG2 main run (internal/workload/gate_g2_test.go, DefaultConfig().Operations = 1000), the 32-seed MUT-0 benchmark, the 108-run TestNullControlMultiShape suite, and the 80-run TestWorkloadDiversityBenchmark MUT-0 suite. These are descriptive results for the tested configurations, not population-level false-alarm guarantees: candidates from the same trace are dependent, and the fixed workload shapes and seeds do not establish independent, identically distributed Bernoulli trials for a rule-of-three bound. db.Ingest workloads are evaluated separately in TestSubsystemDiscovery and TestCaseStudyIngestBenchmark. Enabling `db.Ingest` under the global prefix ("no-hole") oracle or enabling `50%` partial retention surfaces the cross-channel commit-order prefix divergence and `atomicfs` multi-entry directory races described in §9, §10, and §13.

Research question:

> *Can semantic persistence dependencies and durability-contract priors concentrate crash
> testing on fewer crash states while finding consistency failures faster than random selection?*

We address this question through an eight-stage empirical evaluation on CockroachDB's Pebble (v2.1.7):

1. **Stage 1 — Historical single-seed dense-fault outcomes (§2–§7):** These sections report the archived traces and oracle signatures reproducible at `b636fef`, with rankings evaluated offline. Fresh exploration with the Stage 2 source is a different signature experiment.
   - **Zero false alarms (MUT-0):** Every crash candidate in the archived Stage 1 traces (`results/main_mut0/` `go1.27.3` `linux/amd64`, `results/smoke_mut0/` `go1.27.1` `windows/amd64`) recovered to a legal state (2,150 of 2,150 in `results/main_mut0/`, 302 of 302 in `results/smoke_mut0/`); fresh trace re-recording varies slightly across Go/Pebble builds (e.g., fresh `MUT-0` smoke records ~295 events / 284 candidates, all valid, and fresh `MUT-1` smoke records ~284 events / 262 candidates with 174 valid and 88 violations vs. archived `smoke_mut1` 305 events / 280 candidates / 88 violations) because Stage 1 is an archived-trace offline evaluation.
   - **Dense fault detection (MUT-1..MUT-4):** Every seeded fault was detected (28%–50% failure density), exposing lost acknowledged writes, malformed manifests, and corrupt tables.
   - **Topological reachability pathology:** In Stage 1 archived 1,000-op runs (`results/main_mut1..4/positions.csv`), `B0` first failure is `1` on all four faults (`1–3` across 1,000 random shuffles in `random_x1000`), whereas naive topological reachability (`B4`, `combined`) requires `13–61` crashes (`55, 13, 39, 61`). In the Stage 2 32-seed 120-op benchmark (`results/benchmark_summary.csv`, `MUT-1..MUT-4`), `B0` (`Uniform Random`) median $k_1$ is `2.00–3.00` (`2.00, 2.00, 2.00, 3.00`), while `B4` (`combined`) median $k_1$ is `13.00–123.00` (`51.00, 13.00, 37.00, 123.00`). High downstream reachability early in the stored trace led `B4` to expend its initial testing budget before the first synchronous write is acknowledged (event 57 of 2,427 in `main_mut1`), where rollback to the initial state is legal.
   - **Signature coverage:** On historical MUT-1, B6 reached 13 signatures in 100 picks versus a B0 mean of 9.1 and B5's 7. B5 nevertheless reached all 15 first (§4.2–4.3).

2. **Stage 2 — 32-seed in-sample benchmark and ordering ablation (§8):**
   - Across 32 deterministic seeds (`results/benchmark_per_seed.csv`, `MUT-1..MUT-9`, 288 unique `(fault_id, seed)` pairs, `95,848` evaluated crash states; `MUT-7` is an Options Dir Sync control that fires (suppressing 2 directory syncs on `db`) with 0 observed failures, excluded from paired statistical tests), `DCG` achieves optimal $k_1 = 1.00$ [1.00, 1.00] across all active fault models (`MUT-1..6`, `MUT-8`, `MUT-9`), with 0 false alarms on `MUT-0` (`10,920` evaluated crash states in the separate 32-seed in-memory null control).
   - On the 237 active seed-runs, DCG and DCG-FlagOnly each recorded 112/0/125 wins/losses/ties against R2 on `k1_single` and tied each other on all 237 draws. On per-seed shuffle means, DCG beat DCG-FlagOnly on 13 and tied on 224. The two strategies share scored representative selection; the comparison does not isolate binary flags.

3. **Stage 3 — Parameterized & Stochastic Fault Generalization (`MUT-X1..X5`) and Out-of-Contract Control (`MUT-X6`) (§8.4):**
   - The parameterized $k$-index (`MUT-X1..X3`), stochastic probability-$p$ (`MUT-X4..X5`), and out-of-contract silent write-loss (`MUT-X6`) fault families were committed to `internal/faults/faults.go` on `2026-11-01` (`c67a44a`, prior to tag `v1.0-dcg-pr-freeze`). The accounting-corrected `v1.1.3-evaluation-freeze` (`0c79236b1982`) regeneration (updating `v1.1.2-evaluation-freeze`, `f9202dfca579`) records **246 wins / 1 loss / 48 ties** against `R2` on single-draw `k1_single` across the 12 analyzed in-contract settings (Holm-adjusted one-sided sign test $p \le 0.006$, `alternative='greater'`, with mean $k_1$ speedups of approximately $2.0\times\text{--}19.9\times$ and a single `MUT-X4_p04` loss) and `295/0/0` on expected-rank `k1_failure_mean`; `MUT-X6` remains non-significant (`21/38/4` on `k1_single`, Holm-adjusted one-sided $p = 1.0$) and includes regressions.
   - `v1.0-dcg-pr-freeze` (`67bbe7d`) records the original chronology. Commit `3c492bd` changed features and ranking before `v1.1.2-evaluation-freeze` (`f9202dfca579`). The `v1.1.3-evaluation-freeze` (`0c79236b1982`) Stage 2 campaign reevaluates known settings; it is not a new blind holdout (§15.2).

4. **Stage 4 — Real-World Case Study 1: CockroachDB Pebble Issue `#5825` (`MUT-0` vs. `BARRIER-5825`) & Partial-Retention Prior (`DCG-PR`) (§9):**
   - Reproduces the failure reported in Pebble `#5825` under deterministic 50% partial retention with forced manifest rotation (`MaxManifestFileSize = 1`, rotating once per memtable flush; under Pebble's default 128 MB manifest threshold rotation is rare and 0%-first ordering remains appropriate for non-rotating workloads). Under `MUT-0`, 58 `open_error:not_exist` failures occur across 25 of 32 seeds (19 during initial database creation of `MANIFEST-000001` before client op 1); no failures are observed under `BARRIER-5825`. On the accounting-corrected freeze, `DCG-PR` reduces median $k_1$ from $203.00$ (0%-first `DCG`, mean $243.84$) and $156.50$ (`B0`, mean $192.72$) to **2.00** [2.00, 5.00] (mean **12.40** [1.00, 31.90], $S_{25} = 1.84$, $S_{100} = 1.84$, $AUC\text{ Failures} = 0.9112$, $AUC\text{ Bugs} = 0.9786$); excluding the 19 creation-window failures moves `DCG-PR` median/mean from `2.00/12.40` to `3.50/3.77` and `DCG` from `203.00/243.84` to `265.00/289.05` (preserving the ranking while clarifying that the `2.00/12.40` and `101.5`-fold headline figures include creation-window failures).

5. **Stage 5 — Checkpoint-enabled workload (`MUT-0` vs. `BARRIER-CKPT`) (§10):**
   - The baseline had 53 failures across 31 of 32 seeds and the barrier arm had none. The endpoint is any failure, including primary database initialization. Results are mixed across both co-equal estimands: on `k1_failure_mean`—the current primary estimand (adopted in commit `597afe6` after correcting B0 mean-vs-median aggregation in `v1.1.2`/`f9202df`; prior to `597afe6`, `analysis/paired_stats.py` used single-draw `k1_single` as primary)—DCG-PR/R2 has 19/12/0 wins/losses/ties (one-sided sign $p=0.141$, non-significant; Wilcoxon $p=1.08\times 10^{-3}$), and co-equally on `k1_single` DCG-PR/R2 has 23/8/0 (one-sided sign $p=0.00534$). DCG-PR's distribution is bimodal (15 seeds at pick $\le 3$, 16 seeds at picks 246–337), yielding median/mean **246.00/156.90** (outperformed on both median and mean by `sync-boundary (B6)` at `74.00/95.48`). These are not checkpoint-only discovery statistics.

6. **Stage 6 — Candidate Universe Scaling (`120..1,200` ops) & Multi-Shape Null Control (`108` runs) (§11–§12):**
   - On `MUT-5`, as candidate universes grow from ~338 to ~2,958 states, `DCG` maintains $k_1 = 1.00$ at all four evaluated operation counts (mean planning time $12.2\text{ ms}$, max $18.0\text{ ms}$ at 1,200 ops), while the measured discovery costs of `R2`, `R1`, `B0`, and `LIFO` increase. This finite experiment does not establish asymptotic complexity. Across 108 unfaulted runs spanning 12 workload shapes (57,050 crash states), there are **0 observed failures** (0 violations, 0 open errors, 0 panics, 0 hangs). Correlated candidates and fixed test configurations do not support an independent-trial confidence bound on a population false-alarm rate.

7. **Stage 7 — Pebble Subsystem Source Audit, Workload Extension & Empirical Crash-Consistency Evaluation under Unfaulted MUT-0 (§13.1–§13.4):**
   - Targeted source audit of Pebble v2.1.7 ingestion, format-version markers, atomic markers, and checkpoints (`ingest.go:1490`, `version_set.go:649`, `commit.go:289`, `format_major_version.go:486,500`, `vfs/atomicfs/marker.go:189`, and `checkpoint.go` atomic marker `Move` calls at `287`, `596` and explicit `dir.Sync()` at `448`).
   - Evaluated Workload A (Ingestion), Workload B (Format Ratcheting), and Workload C (Combined Stress) under `MUT-0` across policies `[0, 50, 100]` (5,424 candidate states in `results/subsystem_discovery.csv`). Across all 5,424 evaluated states (excluding the 21 `open_error` states from key-value checks), Pebble v2.1.7 exhibits **0 `durably_committed` rule diagnoses and 0 recovery panics**. Simultaneously, the audit exposed two distinct behaviors under `MUT-0`: (1) an **input-dependent cross-channel `prefix` ordering divergence** during non-overlapping Direct (non-flushable) `db.Ingest` (`40` prefix violations in Workload A, analyzed across 32 seeds in §13.5), and (2) **50%-retention intra-operation directory races (`open_error`)** when a crash occurs inside the multi-entry window between `MANIFEST-*`/`.sst` creation and `dirFD.Sync()` (21 total open errors: 9 during initial DB creation before op 1 and 12 during mid-workload rotation/checkpointing).

8. **Stage 8 — Direct (non-flushable) `db.Ingest` 32-Seed Case Study, Barrier Intervention (`BARRIER-INGEST`) & Multi-Distribution Workload Generalization (§13.5, §14):**
   - **Cross-Channel Prefix Hole:** Under unpatched `MUT-0` (`BarrierIngest: false`), direct (non-flushable) ingest bypasses WAL, incrementing sequence number $s_2 > s_1$ and committing via MANIFEST fsync while earlier un-synced WAL writes at $s_1$ remain unpersisted. Across 32 seeds, under endpoint (`0%/100%`) retention, **22 of 32 seeds** exhibit prefix violations (276 total failures; `casestudy_ingest_test.go` detects non-flushable ingestion without inspecting destination level, 66 of 276 violations across 7 seeds preceded any L0-specific direct placement, and 4 of the 10 zero-failure seeds `3, 5, 8, 26` still had direct placements). `DCG-PR` and `DCG` achieve median/mean $k_1 = 1.00/2.18$, compared with R2 22.00/27.00 and accounting-corrected B0 23.50/34.32. The paired one-sided DCG/R2 comparison (identical to DCG-PR under 0%/100% retention) is 22 wins, 0 losses, and 0 ties (one-sided sign $p=2.38\times 10^{-7}$, exact DP Wilcoxon $p=2.38\times 10^{-7}$) on both `k1_single` and `k1_failure_mean`.
   - **Barrier Intervention (`BARRIER-INGEST`):** Pre-ingest WAL flush via `db.LogData(nil, pebble.Sync)` commits a zero-byte sync record forcing `SyncData()` on the active WAL before MANIFEST version edit. Under `BARRIER-INGEST`, no prefix violations were observed across the 32 evaluated seeds ($S_{25}=0.00, S_{100}=0.00$), compared with 276 failures across 22 seeds without the intervention.
   - **Multi-Distribution Workload Generalization:** Across 5 presets, 16 seeds, and 4 fault models, unfaulted MUT-0 produces zero failures in all 80 trials (`ycsb-b/MUT-5` also has 0 failures across all 16 seeds, leaving 14 failing settings). On the 14 failing preset/fault settings, DCG has lower mean $k_1$ than corrected B0 on 14/14 and R2 on 13/14, with a **16/16 seed-level loss** on `delete-heavy/MUT-1` (`0/16/0` vs. `R2`, mean $k_1 = 3.00$ vs. `2.37`, reverse one-sided sign $p = 1.53\times 10^{-5}$). DCG $S_{25}$ matches or exceeds R2 on 14/14 (strictly higher on 9, tied on 5). Representative sparse-fault means include `ycsb-f/MUT-5` DCG/R2/B0 1.00/8.49/39.71 and `overwrite-heavy/MUT-5` 1.00/9.40/22.99.

---

## 2. Method

### 2.1 System under test

For detailed architectural component breakdowns and the formal VFS crash consistency model, see [docs/architecture.md](architecture.md) and [docs/crash-model.md](crash-model.md).

- **Engine:** Pebble `v2.1.7` (`github.com/cockroachdb/pebble/v2`), unmodified [15].
- **Recording:** Pebble runs on `vfs.NewCrashableMem()` wrapped by a recording filesystem that logs
  every mutating call with its payload, write category and open-handle identity, together
  with client operation markers and engine listener events.
- **Crash states:** for a cutoff *k* the trace prefix `1..k` is replayed into
  `vfs.NewCrashableMem()` and cloned with a retention policy of 0% or 100% of the unsynced
  data. Pebble is reopened on the clone with a panic-safe logger and a timeout, the
  structure is checked (`CheckLevels`, forward/backward iteration), and the contents are
  dumped.
- **Oracle:** the recovered contents must equal one whole client state between the state
  after the last acknowledged synchronous write and the state after the last write begun
  before the cutoff. A match below that bound is `durably_committed`; a match with an
  interior state of a batch is `atomic_batch`; anything else is `prefix`. Open errors,
  panics and hangs are separate outcome classes.
- **Signatures:** a violation's signature hashes its rule, the kind of the first divergent
  operation, and the write categories of the files and directory entries pending at the
  cutoff. Violations with the same rule and operation therefore stay distinct when
  different kinds of files were exposed at the crash.
- **Representative selection and coverage:** `StateKey` describes dirty spans and pending namespace operations, not durable bytes or client acknowledgments. Equal keys do not guarantee equal images or equal oracle verdicts. $S_B$ counts distinct failing `(StateKey, retention)` classes among the first $\min(B,N)$ candidates of a ranking of size $N$ (§7.1).

### 2.2 Workloads

| Name | Config | Operations | Keys | Value size | Sync | Flush |
|---|---|---|---|---|---|---|
| main | `experiments/configs/main.json` | 1,000 | 64 | 128 B | every 10th mutation | every 100 ops |
| smoke | `experiments/configs/smoke.json` | 100 | 16 | 64 B | every 10th mutation | every 50 ops |

Operation mix for both: 50% set, 20% get, 10% delete, 10% two-key batch, 5% range delete,
5% iteration. One sequential client; base seed 42.

### 2.3 Faults

Each fault makes one class of durability barrier return success without syncing, before
the call reaches the recorder, so the trace shows the barrier as missing.

| Fault | Barrier dropped |
|---|---|
| MUT-0 | none (null control) |
| MUT-1 | `Sync`/`SyncData` on write-ahead log files (`pebble-wal`, created or reused) |
| MUT-2 | `Sync`/`SyncData` on manifest files (`pebble-manifest`) |
| MUT-3 | `Sync` on directory handles |
| MUT-4 | `Sync`/`SyncData` on tables written by memtable flushes (`pebble-memtable-flush`) |

The table above lists the Stage 1 dense faults. The full CraConTest evaluation framework encompasses 18 fault and control configurations, including single-sync and windowed faults (`MUT-5` through `MUT-9`, detailed in §8), holdout and out-of-contract faults (`MUT-X1` through `MUT-X6`, detailed in §8.4), and barrier controls (`BARRIER-5825`, `BARRIER-CKPT`, `BARRIER-INGEST`, detailed in §9, §10, and §13.5). See [docs/architecture.md](architecture.md) and `internal/faults/` for full definitions.

### 2.4 Candidate universe

Cutoffs are selected from the trace (the pretrace state, every namespace mutation, every
write with a positive length, every successful barrier, the event just before each
successful barrier or rename, and the end of every mutating client operation), each
combined with the 0% and 100% retention policies and one derived seed. Every candidate is
executed exactly once; strategies are compared offline against the stored outcome table
and never see outcomes.

### 2.5 Strategies

1. **B0 random:** a seeded shuffle of the universe. Budget curves average 10 fixed seeds
   (1, 2, 3, 4, 5, 42, 100, 777, 1337, 2026); discovery positions use 1,000 seeds
   (10000–10999).
2. **B4 combined:** greedy order by `Desc + CrossFile + Semantic + Novelty` (all weights 1),
   where `Desc` and `CrossFile` count later persistence events reachable in the dependency
   graph, `Semantic` marks events inside client writes, with a write category, or named by
   an engine event, and `Novelty` rewards a not-yet-selected persistence state.
3. **B5 representative:** the first candidate of each distinct (persistence state,
   retention) group, then the rest, both in trace order.
4. **B6 sync-boundary:** candidates immediately before a successful sync or rename first,
   then the rest, both in trace order.

### 2.6 Measures

- **Discovery curves:** failures and distinct violation signatures within the first *n*
  candidates of each ranking.
- **Discovery positions:** the position in a ranking of the first failure of any class,
  and the position at which every failure kind has appeared. A failure kind is a
  violation's `v1:<sha256>` signature, or a normalized `open_error`, `panic`, or
  `hang` signature (`v1:open_error:<reason>`, `v1:panic:<reason>`, `v1:hang:<reason>`). Positions count all failures, so they also cover faults
  that make recovery fail rather than lose data.

---

## 3. Acceptance Results

| Gate | Result |
|---|---|
| G1 replay fidelity | 1,000-op recording, 2,322 events (225 KB trace). At 20 seeded cutoffs the replayed 100%-retention state is byte-identical to the live state, and every replayed state reopens. Replay plus clone ≈0.5 ms per cutoff. |
| G2 null control | Every endpoint candidate of a fresh 1,000-op MUT-0 recording (≈2,140 candidates) is valid: 0 violations, open errors, panics, hangs or oracle errors (≈7 s). |
| G3 graph labels | On a 1,000-op trace (≈2,510 events, ≈1,073 cutoffs) every candidate has an operation label and a category set; ≈173 distinct persistence states; build time ≈12 ms. Binary `Semantic` saturated at 96.28% (1,034 / 1,074 cutoffs), providing minimal discrimination in Stage 1 and motivating the Stage 2 replacement by 5-tier `CutoffTier` (`SemanticTier`) and `ContractFeatures` while preserving v1 `Semantic` for B4 backward compatibility (§5, §6). |
| G4 discovery curves | Curves and positions for B0, B4, B5 and B6 are computed from the stored outcome tables, without re-executing any candidate. |

Counts in G1–G3 vary by a few events between recordings because Pebble schedules background
work itself; every reported experiment is computed from a stored trace.

---

## 4. Results

### 4.1 Outcomes per fault (main workload)

| Run | Events | Candidates | Failing | Failure class | Failure kinds |
|---|---|---|---|---|---|
| `main_mut0` | 2,510 | 2,150 | 0 (0%) | — | 0 |
| `main_mut1` WAL sync | 2,427 | 1,978 | 865 (44%) | `durably_committed` violation | 15 |
| `main_mut2` manifest sync | 2,494 | 2,112 | 1,047 (50%) | open error: malformed manifest | 1 |
| `main_mut3` directory sync | 2,480 | 2,048 | 999 (49%) | `durably_committed` violation | 3 |
| `main_mut4` flushed-table sync | 2,500 | 2,124 | 594 (28%) | open error: table size differs from manifest | 1 |

Under MUT-3 the crash loses directory entries that were never synced, so recovered data is
missing although the files themselves were synced. Under MUT-2 and MUT-4 Pebble refuses to
open, which is the correct reaction to a damaged manifest or table: these are durability
failures reported as open errors rather than silently wrong contents.

### 4.2 Discovery positions

Positions are 1-based; lower is better. Random: median over 1,000 seeds with the
10th–90th percentile. Data: `results/<run>/positions.csv`.

**Table 1. First failure of any class.**

| Run | Random | B6 sync-boundary | B5 representative | B4 combined |
|---|---|---|---|---|
| `main_mut1` | 2 [1–5] | 17 | 25 | 55 |
| `main_mut2` | 1 [1–4] | 5 | 13 | 13 |
| `main_mut3` | 2 [1–4] | 9 | 25 | 39 |
| `main_mut4` | 3 [1–7] | 39 | 51 | 61 |
| `smoke_mut1` | 2 [1–6] | 17 | 25 | 55 |

**Table 2. All failure kinds found.**

| Run (kinds) | Random | B6 sync-boundary | B5 representative | B4 combined |
|---|---|---|---|---|
| `main_mut1` (15) | 854 [432–1,450] | 1,643 | **299** | 1,703 |
| `main_mut2` (1) | 1 [1–4] | 5 | 13 | 13 |
| `main_mut3` (3) | 27 [9–64] | 49 | 77 | 49 |
| `main_mut4` (1) | 3 [1–7] | 39 | 51 | 61 |
| `smoke_mut1` (6) | 200 [103–266] | **31** | **59** | 197 |

### 4.3 Budget curves for MUT-1 (main run)

**Table 3. Distinct violation signatures within a budget of *n* crashes** (B0: mean over 10
seeds with [min, max]).

| Strategy | 10 | 25 | 50 | 100 | 200 |
|---|---|---|---|---|---|
| B0 random | 3.0 [1, 4] | 5.0 [3, 8] | 7.5 [6, 9] | 9.1 [7, 11] | 11.5 [9, 13] |
| B4 combined | 0 | 0 | 0 | 3 | 4 |
| B5 representative | 0 | 1 | 3 | 7 | 11 |
| B6 sync-boundary | 0 | 4 | **9** | **13** | **14** |

**Table 4. Violations within a budget of *n*.**

| Strategy | 10 | 25 | 50 | 100 | 200 |
|---|---|---|---|---|---|
| B0 random | 4.1 [1, 6] | 9.6 [7, 12] | 19.5 [16, 26] | 41.3 [38, 48] | 85.1 [67, 102] |
| B4 combined | 0 | 0 | 0 | 22 | 72 |
| B5 representative | 0 | 1 | 12 | 36 | 81 |
| B6 sync-boundary | 0 | 5 | 17 | 41 | 62 |

Figures: `results/plot_main_mut1.svg` and the other `results/plot_main_mut*.svg`.
Data: `results/discovery_main_mut*.csv`.

### 4.4 Cost

Replay, crash, recovery and oracle check take about 6.5 ms per candidate on the main
workload (2,150 candidates in 14 s) and about 1 ms on the smoke workload. Per-candidate
cost grows with trace length because each crash state replays a longer prefix.

---

## 5. Discussion

1. **Dense faults favour random order for the first failure.** Under every fault, failures
   begin early and then make up 28–50% of the remaining candidates, so a random draw finds
   one within a few crashes. No ordering can improve much on that, and every guided order
   spends its first candidates on early cutoffs or on a fixed group order.
2. **Why B4 is slowest.** The combined score weights downstream reachability. The events
   with the largest reach are the earliest ones, so B4 starts with cutoffs before the first
   acknowledged synchronous write (event 57 of 2,427 in `main_mut1`), where no
   acknowledged data can be lost. The dependency structure is correct, but reachability
   from an early event does not indicate that a crash there can violate a client guarantee.
3. **Coverage of distinct signatures.** B6 led random at budgets 50, 100 and 200
   on historical MUT-1; B5 did not. For the last of the 15 signatures the order
   reversed: B5 needed 299 picks, random a median of 854, and B6 needed 1,643.
   Signatures include pending-file categories that overlap with the grouping
   features; they are not distinct underlying bugs.
   With faults that have only one to three failure kinds (MUT-2 to MUT-4), random order
   covers them as fast as or faster than any guided order.
4. **The Semantic term saturates.** v1 binary `Semantic` is 1 on 96.28% of cutoffs (`1,034 / 1,074` cutoffs on the 1,000-op trace) because almost every event carries a write category, so it contributes little to B4's order. This saturation directly motivated replacing binary `Semantic` in Stage 2 with the 5-tier `CutoffTier` (`SemanticTier`: `TierManifest`, `TierWAL`, `TierDir`, `TierFlush`, `TierData`) and explicit `ContractFeatures` in `internal/graph/features.go`, while keeping `features.Semantic` unchanged for Stage 1 `B4` backward compatibility.

---

## 6. Stage 1 Limitations

1. **One workload and one seed.** A single YCSB-A-like mix at 1,000 operations (plus a
   100-operation smoke run); no repeated workload seeds, so no confidence intervals beyond
   the spread of random orders.
2. **Dense faults only.** Each fault drops a whole class of barriers, so a large share of
   crash points fail. A fault that affects only a few crash points has not been evaluated.
3. **Signature definition.** Distinct-signature counts depend on the categories included
   in signatures, which overlap with the state used by B5 (§5).
4. **Endpoint retention only.** 0% and 100% retention; intermediate policies were not
   evaluated.
5. **In-process recovery and a VFS-level crash model.** Exploration runs in one process with
   a timeout, and crashes are simulated at the filesystem interface; device-level behaviour
   is out of scope.
6. **Binary Semantic saturation.** v1 binary `Semantic` saturated at 96.28% (`1,034 / 1,074` cutoffs), failing to discriminate critical metadata commits from background data writes until replaced by Stage 2's 5-tier `CutoffTier` and POSIX `ContractFeatures`.

---

## 7. Conclusion

The historical Stage 1 oracle found no failures on its unfaulted control and detected each injected dense fault. On the four main fault traces, random reached a first failure in a median of 1–3 tests versus 13–61 for B4. On MUT-1, different orders exposed different historical signatures at a fixed budget; their counts depend on the oracle revision, not just the trace.

### 7.1 Scope of StateKey Equivalence Partitioning

CraConTest orders representatives of feature classes before other candidates. It still evaluates the full universe. `StateKey` is not a disk-image hash:
- **Finer than the disk image on pending entries:** Because `keyPending` includes the `trace.Event` ID at which the namespace mutation occurred, two crash states with identical pending files created at different event points yield distinct `StateKey`s.
- **Coarser than the image or oracle:** In the [main MUT-0 trace](../results/main_mut0/trace.json), cutoffs 57 and 89 have the same clean key, although event 88 appends 2,050 WAL bytes and event 89 syncs them. Client acknowledgments can also change oracle bounds without changing the key. Equality means equal tracked features, not interchangeable crash tests.

These findings directly motivated the Stage 2 investigation presented in Section 8: evaluating ranking strategies on sparse and lifecycle-triggered faults where most crash points are harmless (e.g. dropping a single $k$-th WAL sync or second manifest sync), evaluating across 32 deterministic workload seeds with 95% confidence intervals, and replacing blind graph reachability with explicit POSIX durability-contract priors (`internal/graph/features.go`).

---

## 8. Multi-Seed Benchmark, Root Causes, and Contract-Guided Evaluations

For complete per-seed metric dumps, individual benchmark logs, and paired statistical test scripts, refer to [docs/benchmark-report.md](benchmark-report.md) and `results/`.

### 8.1 Why Naive Topological Reachability (B4) Underperforms Random on Dense Faults

The Stage 1 evaluation established that the combined dependency heuristic (**B4**) underperformed uniform random selection (**B0**) on MUT-1, finding a first violation at median position 55 compared to B0's median position 2. Our root-cause investigation identified two fundamental structural defects in topological reachability heuristics:

1. **Downstream reachability bias:** Early vertices on long dependency paths can have many descendants. This does not imply monotone reachability across incomparable vertices in trace order. On the stored MUT-1 run the combined score favored early cutoffs.
2. **Pre-acknowledgment cutoffs:** On `main_mut1`, all of B4's first 50 picks preceded the first synchronous acknowledgment (event 57 of 2,427). Rollback was permitted there, and none of these picks failed. This observation does not rule out open errors or structural failures before an acknowledgment in other workloads.
3. **Candidate Universe Uniformity Within Fault vs. Variation Across Faults:** Within each `(seed, fault)` execution, all ranking strategies evaluate an identical candidate universe. Across fault models, however, candidate universe sizes vary (e.g. 1,978 to 2,150 candidates on the 1,000-op run; ~338 to ~2,958 on scaling runs) because `faults.FS` intercepts and drops specific sync barriers before they reach `vfsrec.FS`, altering the number of recorded events and cutoffs in the trace.

### 8.2 Ranking Strategies and Baselines

To address these limitations, the expanded evaluation incorporates principled space partitioning and concrete durability contract invariants:

1. **Rigorous Baselines (R1 and R2):**
   - **R1 (0%-Retention-First):** Recognizes that storage consistency violations manifest primarily when dirty unpersisted bytes are dropped upon crash. `R1` partitions the candidate universe by retention policy and exhaustively tests 0% retention before testing 100% retention.
   - **R2 (State-Representative Random):** Partitions 0% retention candidates into equivalence classes by canonical persistence state key (`StateKey`), selecting boundary-adjacent representatives within each `StateKey` class using graph features (`BeforeBoundary`, `BarrierProximity`, and canonical order `candidate.Less`) before shuffling classes and evaluating redundant cutoffs afterward. Note that `R2` is CraConTest's internal `StateKey` equivalence-class baseline—**not** a re-implementation of Pathfinder's full C++/LLVM syscall-function subgraph isomorphism and DPOR model checker—so comparisons against `R2` measure the intra-framework gain of adding POSIX durability-contract priors onto `StateKey` partitioning rather than a head-to-head comparison against the Pathfinder tool. On `MUT-5`, corrected mean $k_1$ is 13.04 for R2 versus 33.75 for B0.
2. **RHG (Risk-Horizon Guided / B7):**
   - RHG ranks representatives by reachable uncommitted hazards. Its normalized failure AUC ranges from 0.6896 on MUT-8 to 0.8520 on MUT-6 across the eight active in-sample settings, and from 0.4663 on MUT-X6_k9 to 0.8649 on MUT-X3_k3 across the 15 active parameterized/control settings.
3. **DCG (Durability-Contract Guided / B8) & DCG-FlagOnly (Ablation):**
   - Trace-derived durability-contract analysis that directly encodes the contract indicators as POSIX durability-contract priors instantiated for Pebble:
     - **Indicator 1 (`AckSyncMissing`):** Captures all error-free acknowledged mutating client operations (`ackOps`, including `NoSync` writes since `OpBegin`/`OpEnd` carry no `Sync` flag) and recomputes `UnpersistedAckOps` per cutoff by checking both uncovered `dirtySpans` and unsynced parent directory entries (`!fi.dirEntrySynced || unsyncedDirs[fi.parentDir]`).
     - **Indicator 2 (`DanglingTableCount`):** Identifies dangling SST references where the manifest references an unpersisted table (gated on manifest commitment `fi.committedInManifest`) as well as uncommitted MANIFEST edits tracked via `manifestDirtyUncommitted` and `closedWhileDirty` setting `MaskDanglingTable`.
     - **Indicator 3 (`UnsyncedDirectoryRename`):** Flags directory hazards from `pendingRenames` (`isCrit` includes `MANIFEST*`, `CURRENT.*`, `marker.manifest.*`, and `OPTIONS*`; `pendingCount` counts all violating renames, gating `OPTIONS*` and `.log` renames on `len(ackSyncOps) > 0`).
     - **Lifecycle / Partial Indicators (`HasClosedDirtyLog` & `UnsyncedDirEntryCount`):** Tracks WAL files closed while holding dirty unpersisted bytes (`HasClosedDirtyLog` / `DirtyLogBytes`) and multi-entry unsynced directory populations (`UnsyncedDirEntryCount`) for partial-retention races.
   - **Performance and scope:** The indicators inspect the same missing barriers that the synthetic faults suppress. Frequent first-candidate discoveries are observations on those mechanisms, not predictions for arbitrary faults. DCG-FlagOnly retains the full scored representative selector. No failures were observed on the 32 evaluated MUT-0 endpoint runs.

### 8.3 32-Seed Benchmark Summary Tables

> **Per-Seed Shuffle Aggregation & Summary Statistics:** `v1.1.2-evaluation-freeze` (`f9202df`) corrected B0 mean-vs-median aggregation in code, though its committed tree still carried CSVs stamped with earlier commits (`6eecbf865107` / `ff6ac305e3e2`); it is superseded by `v1.1.3-evaluation-freeze` (`0c79236b1982`), where corrected B0 means match the closed-form uniform expectation $(N+1)/(m+1)$ within ~2% (e.g., `MUT-1` `2.41 -> 2.73`, `MUT-X1_k2` `25.53 -> 34.22`). Under `v1.1.3-evaluation-freeze` (`0c79236b1982`), `R1`, `R2`, `DCG-FlagOnly`, and `B0` record per-seed means over 100 ranking shuffles in the main benchmark; B0 also retains shuffle medians and percentiles. The summary CSV's median $k_1$ column for randomized baselines (`multiseed.go:506`) computes the **pooled median across all `active_seeds x 100` shuffle draws** (e.g., checkpoint `B0` pooled median `204.00` over 3,100 draws, distinct from the median of the 31 per-seed medians `232.50` and distinct from `scaling_mut5_summary.csv`'s mean of per-seed shuffle medians). `ClusterBootstrapCI95` (`multiseed.go:549-557`) clamps endpoints to `[1, universe]`, and `multiseed.go:295` uses a compact 3-decimal Student-t table (~0.01 endpoint difference on ~1.5% of deterministic CIs vs. full-precision SciPy); minor 1–2 byte MANIFEST/WAL record variation can also occur across repeated trace recordings. For uniform B0 sampling without replacement from $N$ candidates containing $m>0$ failures, the theoretical first-failure expectation is $E[K_1]=(N+1)/(m+1)$. A finite shuffle mean estimates this expectation; it is not identical to it by construction. R1, R2, and DCG-FlagOnly impose additional ordering or partitioning and do not share that uniform-permutation expectation. The ingest and diversity evaluations use 50 shuffles, and the diversity smoke checks use 10. `analysis/paired_stats.py` aligns its primary summary table (means, ratios, CIs, and paired tests) on `k1_failure_mean` (imputed on missed failures), separately reports single-draw (`k1_single`) paired sign/Wilcoxon tests when `k1_single` differs, and excludes settings with fewer than 8 failing seeds from the Holm family (in addition to zero-failure settings such as `MUT-X2_k4`/`k5`). In `internal/exp/benchmark.go`, the markdown `B0` P10/P90 column also filters to failing runs. Note that `MUT-0` in Table 8.1/Table 8.2 below summarizes the separate 32-seed null-control verification (`TrackMUT0: true`); `results/benchmark_summary.csv` and `results/benchmark_per_seed.csv` export `MUT-1` through `MUT-9` only.
>
> **Active-Seed Convention & Signature-Based AUC:** Summary CSV means for $k_1$, $S_{25}$, $S_{100}$, and AUC average strictly over **active seeds** (seeds with at least one failure—e.g., 13/32 active seeds on `MUT-6`, where active-seed `RHG` AUC is `0.8520` vs. `0.3461` over all 32 seeds), whereas per-seed CSVs include zero-failure rows. Additionally, `"AUC (Bugs)"` / `"distinct bugs"` counts **distinct oracle signatures** (which depend on oracle signature grouping—e.g., 15 signatures at `b636fef` vs. 10 merged signatures at `HEAD` on `main_mut1`), not distinct upstream bug IDs.

Across 32 deterministic workload seeds (`95,848` evaluated crash states across `MUT-1..MUT-9`, 288 unique `(fault_id, seed)` pairs; `MUT-7` is an Options Dir Sync control that fires—suppressing 2 directory syncs on `db` at the trace level—with 0 observed failures, excluded from paired statistical tests, and `MUT-0` is evaluated separately in the `10,920`-state in-memory null control):

#### Table 8.1: Cost-to-First-Failure ($k_1$ Mean [95% CI])

First-failure costs are conditional on a seed having a failure. For controls with no failures, the CSV's `0.00` is a sentinel for no discovery, not a failure found at zero cost.

| Fault Model | Fault Description | Failure Density | DCG | DCG-FlagOnly | RHG | R2 | R1 | LIFO | B6 | B0 |
|---|---|---|---|---|---|---|---|---|---|---|
| **MUT-0** | Null Control (No Fault) | 0.0% | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **MUT-1** | All WAL Syncs Dropped | 36.4% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 1.40 [1.37, 1.44] | 1.38 [1.34, 1.42] | 5.00 [5.00, 5.00] | 17.00 [17.00, 17.00] | 2.73 [2.61, 2.84] |
| **MUT-2** | MANIFEST Syncs Dropped | 47.3% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 1.17 [1.15, 1.20] | 1.05 [1.04, 1.06] | **1.00** [1.00, 1.00] | 5.00 [5.00, 5.00] | 2.10 [2.03, 2.17] |
| **MUT-3** | Directory Syncs Dropped | 42.5% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 1.42 [1.39, 1.46] | 1.17 [1.15, 1.19] | **1.00** [1.00, 1.00] | 9.00 [9.00, 9.00] | 2.32 [2.24, 2.41] |
| **MUT-4** | SST Flush Syncs Dropped | 29.8% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 1.93 [1.87, 2.00] | 1.68 [1.63, 1.73] | **1.00** [1.00, 1.00] | 31.62 [31.24, 32.01] | 3.42 [3.27, 3.57] |
| **MUT-5** | Sparse $k$-th WAL Sync Dropped ($k=1$) | 2.7% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 13.04 [12.64, 13.47] | 16.88 [16.21, 17.55] | 262.25 [258.20, 266.30] | 17.00 [17.00, 17.00] | 33.75 [32.30, 35.22] |
| **MUT-6** | Second Manifest Sync Dropped | 0.8% | **1.00** [1.00, 1.00] | 1.19 [1.16, 1.21] | 14.08 [13.50, 14.65] | 7.59 [7.19, 7.99] | 20.72 [19.28, 22.26] | 101.00 [97.37, 104.63] | 43.15 [42.38, 43.93] | 41.24 [38.41, 44.10] |
| **MUT-7** | Options Dir Sync (Fires, 0 Observed Failures) | 0.0% | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **MUT-8** | Compaction SST Sync Drop | 15.2% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 3.42 [3.30, 3.54] | 3.32 [3.17, 3.48] | **1.00** [1.00, 1.00] | 55.25 [54.85, 55.65] | 6.49 [6.19, 6.80] |
| **MUT-9** | Single $k$-th Directory Sync Drop | 41.4% | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | **1.00** [1.00, 1.00] | 1.38 [1.34, 1.41] | 1.20 [1.18, 1.23] | **1.00** [1.00, 1.00] | 17.00 [17.00, 17.00] | 2.42 [2.33, 2.51] |

#### Table 8.2: Distinct failing `(StateKey, retention)` classes within 25 and 100 candidate tests (means)

| Fault Model | DCG ($S_{25}$ / $S_{100}$) | DCG-FlagOnly | RHG | R2 | R1 | LIFO | B6 | B0 |
|---|---|---|---|---|---|---|---|---|
| **MUT-1** | **25.00** / **28.00** | **25.00** / **28.00** | 18.00 / **28.00** | 17.50 / **28.00** | 12.13 / 23.63 | 7.00 / 12.66 | 5.00 / 13.00 | 7.38 / 17.66 |
| **MUT-2** | **25.00** / **33.00** | **25.00** / **33.00** | 24.00 / **33.00** | 21.12 / **33.00** | 8.68 / 22.88 | 7.00 / 11.34 | 11.00 / 30.00 | 5.88 / 13.91 |
| **MUT-3** | **25.00** / **27.00** | **25.00** / **27.00** | 21.03 / **27.00** | 17.24 / **27.00** | 7.19 / 18.94 | 7.16 / 12.06 | 9.00 / 21.00 | 5.00 / 11.29 |
| **MUT-4** | **21.69** / **21.69** | **21.69** / **21.69** | 16.69 / **21.69** | 12.60 / **21.69** | 5.39 / 14.60 | 8.00 / 12.25 | 0.00 / 16.69 | 3.66 / 8.67 |
| **MUT-5** | **2.00** / **2.00** | **2.00** / **2.00** | 1.81 / **2.00** | 1.31 / **2.00** | 0.89 / 1.58 | 0.00 / 0.00 | 1.00 / 1.00 | 0.53 / 1.22 |
| **MUT-6** | **4.00** / **4.00** | **4.00** / **4.00** | 3.00 / **4.00** | 2.68 / **4.00** | 0.95 / 2.97 | 0.00 / 1.00 | 0.00 / 3.00 | 0.52 / 1.77 |
| **MUT-7** | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| **MUT-8** | **12.88** / **12.88** | **12.88** / **12.88** | 7.88 / **12.88** | 6.73 / 12.80 | 3.30 / 8.45 | 8.00 / 11.75 | 0.00 / 9.88 | 2.12 / 5.19 |
| **MUT-9** | **25.00** / **27.00** | **25.00** / **27.00** | 20.00 / **27.00** | 17.75 / **27.00** | 5.61 / 17.49 | 7.00 / 10.94 | 5.00 / 26.00 | 3.31 / 9.79 |

> **MUT-6 Denominators:** Both `results/benchmark_summary.csv` and `analysis/paired_stats.py` restrict `MUT-6` $S_{25}$ and $S_{100}$ averages to the 13 seeds containing failures, giving conditional $S_{25}=4.00$ for DCG and $2.68$ for R2 (whereas averaging across all 32 evaluated seeds gives $52/32=1.62$ for DCG).

#### POSIX Durability Priors & DCG-FlagOnly Ablation

1. **General POSIX Durability-Contract Priors:**
   In the evaluated VFS model, syncing file data does not make a newly created directory entry durable. DCG tracks both kinds of pending work. Directory-entry tracking was added after inspecting MUT-9, so this is a known mechanism. On the exported MUT-9 setting ($k=1$, 41.4% failure density), DCG's $S_{100}=27.00$ versus B0's 9.79; at 25 picks the corresponding means are 25.00 and 3.31.

2. **Ordering ablation:** Full DCG and DCG-FlagOnly first select the same representatives using contract tier, continuous contract score, boundary proximity and risk. DCG-FlagOnly then shuffles representatives within flagged/unflagged tiers and shuffles remaining candidates within its retention groups. On MUT-6 the mean first-failure positions are 1.00 and 1.19, respectively. This comparison changes ordering after selection; it does not identify a separate effect for any one flag, score or tie-breaker.

3. **Early-budget class discovery and crash efficiency ($CE_{25}$):**
   On the evaluated 120-operation traces, representative selection often approaches the available `StateKey` ceiling before budget 100: DCG and R2 match at $S_{100}=28.00$ on `MUT-1`, $33.00$ on `MUT-2`, $27.00$ on `MUT-3`, $21.69$ on `MUT-4`, and $27.00$ on `MUT-9`. The adoption of $k_1$ and $S_{25}$ followed observation of that saturation; these measures were not a newly blind analysis plan.

   **Crash Efficiency ($CE_{25}=S_{25}/25$)** normalizes failing-state discovery at the common budget. Computed from per-seed means before rounding, MUT-1 yields DCG/R2/B0 efficiencies of $1.000/0.700/0.295$, corresponding to mean $S_{25}=25.00/17.50/7.38$. DCG/B0 early-budget coverage ratios are approximately $3.4$, $4.3$, $6.1$, and $7.6$ on `MUT-1`, `MUT-2`, `MUT-8`, and `MUT-9`, respectively. These are coverage ratios at 25 candidate tests, not wall-clock throughput gains.

### 8.4 Parameterized & Stochastic Fault Generalization (`MUT-X1..X5`) and Out-of-Contract Control (`MUT-X6`)

The parameterized $k$-index (`MUT-X1..X3`), stochastic probability-$p$ (`MUT-X4..X5`), and out-of-contract silent write-loss (`MUT-X6`) fault families were committed to `internal/faults/faults.go` on `2026-11-01` (`c67a44a`, prior to tag `v1.0-dcg-pr-freeze`) to evaluate whether the four binary POSIX durability-contract flags generalize across arbitrary sync-drop indices $k$ and drop probabilities $p$ without re-tuning. The accounting-corrected evaluation at `v1.1.3-evaluation-freeze` (`0c79236b1982`, updating `v1.1.2-evaluation-freeze`, `f9202dfca579`) reports **246 wins / 1 loss / 48 ties** against `R2` across the 12 analyzed in-contract settings, with mean $k_1$ speedups of approximately $2.0\times\text{--}19.9\times$ and Holm-adjusted sign-test $p \le 0.006$; the single loss occurs on stochastic `MUT-X4_p04`.

The following settings were known before the current Stage 2 reevaluation (see §15.2 for the chronological freeze):
1. **Evaluation 1 (checkpoint-enabled workload, §10):** Any failure in 32 seeds per arm (`MUT-0` vs. `BARRIER-CKPT`).
2. **Evaluation 2 (Cross-Channel Ordering — Direct (non-flushable) `db.Ingest` Cross-Channel Commit-Order Hole, §13.5)**: Evaluated across 32 seeds (`MUT-0` vs. `BARRIER-INGEST`).
3. **Evaluation 3 (Multi-Distribution Workload Suite, §14)**: 5 workload presets (`ycsb-a`, `ycsb-b`, `ycsb-f`, `overwrite-heavy`, `delete-heavy`) evaluated across 16 seeds and 4 fault models.

Because all parameterized and stochastic fault settings in Table 8.4 involve only 0%- and 100%-retention crash states (no partial-retention intermediates), `dcg-pr` produces an identical ranking to `dcg` on these settings; the table therefore reports `DCG / DCG-PR` as a single column.

| Fault | Fault Family | Seeds Fail (Density) | DCG / DCG-PR — Median $k_1$ [95% CI] | DCG / DCG-PR — Mean $k_1$ | Sync-Boundary (B6) — Median [Mean] | State-Representative (B5) — Median [Mean] | Uniform Random (B0) — Median [Mean] | R2 — Median [Mean] | R1 — Median [Mean] |
|---|---|---|---|---|---|---|---|---|---|
| MUT-X1\_k2 | Delayed WAL Sync ($k=2$) | 32/32 (2.6%) | **1.00** [1.00, 1.00] | **1.00** | 19.00 [19.00] | 27.00 [27.00] | 25.00 [34.22] | 11.00 [12.77] | 13.00 [16.79] |
| MUT-X1\_k3 | Delayed WAL Sync ($k=3$) | 31/32 (2.2%) | **1.00** [1.00, 1.00] | **1.00** | 21.00 [21.00] | 29.00 [29.00] | 32.00 [45.94] | 11.00 [12.88] | 15.00 [21.88] |
| MUT-X1\_k4 | Delayed WAL Sync ($k=4$) | 12/32 (0.4%) | **1.00** [1.00, 1.00] | **1.00** | 23.00 [23.67] | 31.00 [31.67] | 57.50 [77.95] | 11.00 [12.80] | 31.50 [40.47] |
| MUT-X1\_k6 | Delayed WAL Sync ($k=6$) | 32/32 (2.7%) | **1.00** [1.00, 1.00] | **1.00** | 35.00 [35.00] | 43.00 [43.00] | 26.00 [34.66] | 11.00 [12.84] | 13.00 [17.36] |
| MUT-X1\_k9 | Delayed WAL Sync ($k=9$) | 10/32 (0.5%) | **1.00** [1.00, 1.00] | **1.00** | 41.00 [43.40] | 49.00 [51.40] | 46.00 [66.96] | 12.00 [12.94] | 23.00 [34.30] |
| MUT-X2\_k1 | Delayed Manifest Sync ($k=1$) | 32/32 (17.3%) | **1.00** [1.00, 1.00] | **1.00** | 5.00 [5.00] | 13.00 [13.00] | 4.00 [5.63] | 2.00 [2.62] | 2.00 [2.89] |
| MUT-X2\_k3 | Delayed Manifest Sync ($k=3$) | 21/32 (1.4%) | **1.00** [1.00, 1.00] | **1.00** | 61.00 [61.10] | 69.00 [69.10] | 32.00 [42.39] | 6.00 [7.59] | 16.00 [21.35] |
| MUT-X2\_k4 | Delayed Manifest Sync ($k=4$) | 0/32 (0.0%) | 0.00 [0.00, 0.00] | 0.00 | 0.00 [0.00] | 0.00 [0.00] | 0.00 [0.00] | 0.00 [0.00] | 0.00 [0.00] |
| MUT-X2\_k5 | Delayed Manifest Sync ($k=5$) | 0/32 (0.0%) | 0.00 [0.00, 0.00] | 0.00 | 0.00 [0.00] | 0.00 [0.00] | 0.00 [0.00] | 0.00 [0.00] | 0.00 [0.00] |
| MUT-X3\_k1 | Delayed SST Sync ($k=1$) | 32/32 (30.0%) | **1.00** [1.00, 1.00] | **1.00** | 31.00 [31.62] | 41.00 [41.62] | 2.00 [3.35] | 2.00 [2.03] | 1.00 [1.67] |
| MUT-X3\_k2 | Delayed SST Sync ($k=2$) | 32/32 (15.4%) | **1.00** [1.00, 1.00] | **1.00** | 49.00 [49.25] | 59.00 [59.25] | 5.00 [6.48] | 3.00 [3.67] | 2.00 [3.21] |
| MUT-X3\_k3 | Delayed SST Sync ($k=3$) | 32/32 (0.9%) | **1.00** [1.00, 1.00] | **1.00** | 67.00 [67.00] | 77.00 [77.00] | 70.00 [84.86] | 20.00 [19.86] | 35.00 [42.29] |
| MUT-X4\_p04 | Stochastic File Sync ($p=0.04$) | 15/32 (2.7%) | **1.00** [1.00, 1.00] | **1.33** | 21.00 [34.33] | 29.00 [42.87] | 22.00 [38.43] | 9.00 [11.41] | 11.00 [19.91] |
| MUT-X5\_p12 | Stochastic Dir Sync ($p=0.12$) | 14/32 (6.9%) | **1.00** [1.00, 1.00] | **1.00** | 47.00 [42.43] | 58.00 [52.43] | 7.00 [40.72] | 5.00 [10.33] | 4.00 [20.29] |
| MUT-X6\_k2 | Silent WAL Write Loss ($k=2$) | 32/32 (14.6%) | 6.00 [4.00, 6.00] | 6.84 | 21.00 [21.00] | 25.00 [25.00] | 5.00 [7.59] | 5.00 [6.78] | 5.00 [7.14] |
| MUT-X6\_k5 | Silent WAL Write Loss ($k=5$) | 21/32 (8.1%) | 16.00 [13.00, 22.00] | 16.76 | 35.00 [35.00] | 39.00 [39.00] | 6.00 [10.77] | 10.00 [12.62] | 6.00 [10.14] |
| MUT-X6\_k9 | Silent WAL Write Loss ($k=9$) | 10/32 (3.6%) | 3.00 [3.00, 8.00] | 5.60 | 43.00 [45.40] | 47.00 [49.40] | 7.00 [10.82] | 5.00 [6.61] | 7.00 [10.76] |

Each holdout setting ran 32 deterministic seeds at 120 ops/seed (544 total seeds, 17 fault settings) from `v1.1.3-evaluation-freeze` (`0c79236b1982`, updating `v1.1.2-evaluation-freeze`, `f9202dfca579`). The table above is transcribed from the regenerated `results/holdout_summary.csv` and `results/holdout_per_seed.csv`; densities use aggregate failures divided by aggregate candidate counts. `MUT-X2_k4` and `MUT-X2_k5` produced zero failures under all strategies and are excluded from paired statistics: all 32 seeds emit exactly 4 `MANIFEST` syncs, so `MUT-X2_k4` fires (dropping the 4th sync) with 0 failures while `MUT-X2_k5` never fires (identical to `MUT-0`).

**Paired statistical summary** (`python3 analysis/paired_stats.py results/holdout_per_seed.csv "Holdout Faults" MUT-X1_k2 MUT-X1_k3 MUT-X1_k4 MUT-X1_k6 MUT-X1_k9 MUT-X2_k1 MUT-X2_k3 MUT-X3_k1 MUT-X3_k2 MUT-X3_k3 MUT-X4_p04 MUT-X5_p12`):

- **In-contract reevaluation (`MUT-X1..X5`, 12 testable settings, 295 failing seed-runs):** On single-draw `k1_single`, `DCG` / `DCG-PR` records **246 wins / 1 loss / 48 ties** versus `R2` (Holm-adjusted sign $p \le 0.006$, with the single loss on stochastic `MUT-X4_p04`; on expected-rank `k1_failure_mean`, `DCG` records `295/0/0`); mean $k_1$ speedups range approximately **$2.0\times$–$19.9\times$**. The single-draw loss is retained as a result rather than tuned away.
- **Out-of-contract control (`MUT-X6_k2, k5, k9`, 3 settings, 63 failing seed-runs):** `DCG` / `DCG-PR` records **21 wins / 38 losses / 4 ties**, with mean ratios $0.8\times$–$1.2\times$ and Holm-adjusted $p = 1.0$; DCG is worse than R2 on mean $k_1$ for `MUT-X6_k2` and `MUT-X6_k5`, and worse than B0 for `MUT-X6_k5`. This retains the negative result and bounds the claim to contract-visible faults.

---

## 9. Real-World Case Study: Pebble #5825 A/B Benchmark & Partial-Retention Priors

### 9.1 Background: CockroachDB Pebble Issue #5825

Pebble issue #5825 reports a randomized hard-crash failure in which a surviving marker references a missing MANIFEST [12]. During manifest rotation, Pebble creates a new `MANIFEST-*` file and then updates `marker.manifest.*` to point to it before syncing the parent directory. This leaves two unsynced directory entries coexisting in `"db"`. In the CraConTest model:

- **0% retention** — both `MANIFEST-*` and `marker.manifest.*` are dropped together; Pebble falls back to the previous manifest and recovers cleanly.
- **100% retention** — both entries survive; recovery succeeds normally.
- **50% partial retention** — `marker.manifest.*` can survive while `MANIFEST-*` is dropped. Pebble's `Open` follows the surviving pointer and fails with `"file does not exist"`. (Note: for intermediate retention `1..99%`, this project's partial-retention model (`deterministicPartialCloneWithLinks` in `internal/replay/replay.go`) captures exact `fileSyncedBytes` snapshots at each file's latest `Sync`/`SyncData`/`SyncTo`. For each file, shorter in-place rewrites (`len(currBytes) < len(syncedBytes)`) are sampled atomically as a whole truncation decision, hard-linked files stay byte-identical via `linkGroups()`, and otherwise each differing 4KB block is sampled sequentially from the candidate's PCG PRNG stream (`rand.New(rand.NewPCG(0, seed))`) as directory entries are traversed in sorted lexicographical order (`sort.Strings`) and differing 4KB blocks are traversed in ascending offset order. Unsynced directory entries are similarly sampled independently in sorted lexicographical order, as verified in `TestDeterministicPartialCloneStatisticalFidelity` and `TestReplayPartialCloneInPlaceOverwriteAfterSync`, rather than calling Pebble's `MemFS.CrashClone`).

`BARRIER-5825` (Manifest-Rotation Barrier Control) enforces a parent directory `Sync` before creating the new `marker.manifest.*` file. Specifically, when `manifestMarker.Move` invokes `FS.Create("db/marker.manifest.<iter>.MANIFEST-xxxxxx")`, `BARRIER-5825` intercepts the call and runs `maybeSyncParentDir` **before** delegating to `fs.inner.Create`. In the evaluated VFS model, this makes the pending `MANIFEST-xxxxxx` directory entry durable before the marker that references it is created. The feature `UnsyncedDirEntryCount` captures the maximum number of unsynced directory entries coexisting in the same parent at each cutoff; when this value reaches 2, `dcg-pr` promotes 50% partial-retention candidates to the top of the ranking.

### 9.2 Barrier A/B Evaluation (MUT-0 vs. BARRIER-5825)
To test the directory-ordering mechanism, we benchmarked 32 deterministic workload seeds with manifest rotation enabled (`-max-manifest-size 1`) across retention policies 0%, 50%, and 100%:
1. **MUT-0 (Unfaulted Baseline):** 58 total consistency failures occurred across 25 of the 32 seeds (seeds 42, 300, 400, 1006, 1009, 1010, 1021 have 0 failures under partial retention; the remaining 25 seeds have 1–5 failures). Every single failure manifested exclusively on crash candidates evaluated under the **50% partial-retention policy** (~0.17%–0.90% failure density per seed).
2. **BARRIER-5825 (Manifest-Rotation Barrier Control):** By executing parent directory sync (`maybeSyncParentDir`) *before* `fs.inner.Create` when writing marker files, the unsynced `MANIFEST-xxxxxx` entry is flushed to durability prior to marker creation. No failures were observed under BARRIER-5825 across the 32 evaluated seeds. The intervention result is consistent with the hypothesized directory-ordering mechanism within this VFS model; it is not a population-level proof of defect elimination.

### 9.3 Discovery Performance: Post-Hoc Partial-Retention Prior (`dcg-pr`)
Standard durability-contract guided ranking (`dcg`) was designed with the core assumption that durability failures manifest predominantly at 0% retention (losing unpersisted data). Consequently, `dcg` sweeps all 0%-retention candidates first.

Crucially, as a central empirical finding (not a footnote), when evaluated on uninjected 50%-retention multi-entry directory races (`#5825`), **frozen 0%-first `DCG` underperforms uniform random `B0`**: revised `dcg` requires a median $k_1$ of **203.00** [195.00, 264.00] (mean 243.84) to discover the first failure, compared with accounting-corrected uniform random `B0` (median $k_1 = 156.50$, mean 192.72) and representative `B5` (median $k_1 = 62.00$, mean 57.68). This occurs because 0%-retention crashes drop both entries together and recover cleanly, leaving 0%-first DCG searching hundreds of non-failing states.

To target partial-retention directory vulnerabilities, we introduced `dcg-pr` (DCG Partial-Retention Prior). `dcg-pr` groups intermediate (`0 < Policy < 100`) candidates by `(StateKey, Percent)`, picks one canonical representative per group via `isDCGBetterRep` (preferring `UnsyncedDirEntryCount >= 2`), promotes only those selected representatives with `ContractFeatures.UnsyncedDirEntryCount >= 2` into Tier 1 (ahead of the 0%-retention representative sweep), places remaining intermediate representatives after 0%-retention representatives, and places all intermediate non-representatives behind 0%-retention non-representatives. Only with this post-hoc partial-retention prior does `dcg-pr` achieve median $k_1 = \mathbf{2.00}$ (mean 12.40).

| Strategy | $k_1$ Failure Median [95% CI] | $k_1$ Failure Mean [95% CI] | $S_{25}$ Mean | $S_{100}$ Mean | AUC (Failures) | AUC (Bugs) |
|---|---|---|---|---|---|---|
| **DCG-PR (`dcg-pr`)** | **2.00** [2.00, 5.00] | **12.40** [1.00, 31.90] | **1.84** | **1.84** | **0.9112** | **0.9786** |
| **Representative (B5)** | 62.00 [17.00, 95.00] | 57.68 [39.05, 76.31] | 0.48 | 1.44 | 0.8397 | 0.8967 |
| **sync-boundary (B6)** | 53.00 [50.00, 134.00] | 121.64 [60.89, 182.39] | 0.28 | 0.72 | 0.6075 | 0.7824 |
| **combined (B4)** | 14.00 [8.00, 95.00] | 105.80 [50.96, 160.64] | 0.52 | 1.16 | 0.6840 | 0.8100 |
| **Uniform Random (B0)** | 156.50 [129.50, 195.00] | 192.72 [164.84, 219.53] | 0.10 | 0.39 | 0.4993 | 0.6540 |
| **fifo (B1)** | 29.00 [26.00, 230.00] | 175.28 [101.54, 249.02] | 0.00 | 0.52 | 0.5129 | 0.6847 |
| **rhg (B7)** | 203.00 [195.00, 264.00] | 243.84 [219.21, 268.47] | 0.00 | 0.00 | 0.5043 | 0.5616 |
| **0%-Retention Random (R1)** | 238.00 [228.00, 250.00] | 249.58 [239.60, 259.27] | 0.00 | 0.00 | 0.4997 | 0.5515 |
| **State-Representative Random (R2)** | 238.00 [227.00, 250.00] | 248.99 [238.94, 258.79] | 0.00 | 0.00 | 0.5001 | 0.5526 |
| **DCG Flag-Only (Ablation)** | 238.00 [226.00, 250.00] | 249.03 [238.84, 258.84] | 0.00 | 0.00 | 0.5005 | 0.5525 |
| **Durability-Contract Guided (DCG)** | 203.00 [195.00, 264.00] | 243.84 [219.21, 268.47] | 0.00 | 0.00 | 0.5043 | 0.5616 |

In this case study, `dcg-pr` reduces median $k_1$ from 203.00 to **2.00** relative to standard DCG and from 156.50 to **2.00** relative to B0. These are 101.5-fold and 78.3-fold ratios of median discovery positions, respectively, rather than wall-clock speedups; the corresponding ratios of mean $k_1$ are 19.7 and 15.5. The measured AUC is 0.9112 for failures and 0.9786 for signatures. Note that 19 of the 58 `MUT-0` `open_error:not_exist` failures occur during initial database creation (`MANIFEST-000001`, before client op 1), so these `2.00/12.40` and `101.5-fold` headline figures include creation-window failures; excluding those creation-window failures moves `DCG-PR` median/mean from `2.00/12.40` to `3.50/3.77` and `DCG` from `203.00/243.84` to `265.00/289.05` (preserving the ranking). Note also that the `#5825` workload forces frequent manifest rotation via `MaxManifestFileSize = 1` (rotating once per memtable flush), whereas under Pebble's default 128 MB manifest threshold rotation is rare and 0%-first ordering remains appropriate for non-rotating workloads. The result shows that the post-hoc partial-retention prior targets this evaluated directory-race mechanism effectively under forced manifest rotation.

---

## 10. Checkpoint-enabled workload: whole-workload discovery

### 10.1 Background: Checkpoint Directory Sync Omission
In Pebble v2.1.7, `db.Checkpoint(destDir)` creates hard-linked SSTables, `MANIFEST`, and `marker.manifest.*` inside `destDir` before the directory sync in `manifestMarker.Move`. Under 50% partial retention, a crash inside this multi-entry window can retain `marker.manifest.*` while dropping the referenced `MANIFEST-*` or linked SSTable, causing reopening to fail with `open_error`. Upstream commit `15b500fb` later fixed this race by syncing the destination directory after creating the MANIFEST and before creating its marker [13].

The race fixed by `15b500fb` motivated this workload. The exported outcome counts and ranks pool primary database and checkpoint failures; they cannot establish checkpoint-specific discovery or subsystem transfer.

The `BARRIER-CKPT` intervention syncs parent directories on relevant marker operations in both `db/` and `checkpoint/`. A zero-failure barrier arm does not identify the directory responsible for a baseline failure.

### 10.2 Pre-Evaluation Code Freeze & Barrier A/B Evaluation
The first checkpoint is scheduled after 60 workload operations. The current tables reevaluate a known configuration, not a blind test of a new fault class (§15.2).

Across 32 deterministic seeds (`42, 100..900, 1001..1022`) under policies 0%, 50%, and 100% ($N = 18{,}684$ crash candidates across the 32 seeds under MUT-0; $37{,}752$ total across MUT-0 and BARRIER-CKPT):

1. **MUT-0:** The workload had 53 failures across 31 seeds. In the [per-seed CSV](../results/casestudy_checkpoint_per_seed.csv), FIFO (`b1`) first fails at pick 26 on 12 seeds and at 29 on one. Recording and planning initial database creation gives 66 candidates before the first client operation on these seeds. For seeds 600, 1007 and 1022 the early failure is the only one. At most 40 failures on at most 28 seeds could be checkpoint-specific; these are upper bounds, not measured checkpoint counts.
2. **BARRIER-CKPT:** No failures were observed anywhere in the 32 evaluated runs.

### 10.3 Discovery of any failure in the workload

| Strategy | $k_1$ Failure Median [95% CI] | $k_1$ Failure Mean [95% CI] | $S_{25}$ Mean | $S_{100}$ Mean | AUC (Failures) | AUC (Bugs) |
|---|---|---|---|---|---|---|
| **DCG-PR (`dcg-pr`, frozen)** | **246.00** [3.00, 307.00] | **156.90** [100.25, 213.56] | **0.55** | **0.55** | **0.6346** | **0.7337** |
| **sync-boundary** | 74.00 [71.00, 74.00] | 95.48 [58.37, 132.60] | 0.23 | 0.87 | 0.7497 | 0.8382 |
| **Representative** | 86.00 [17.00, 356.00] | 170.10 [109.41, 230.78] | 0.39 | 0.71 | 0.6213 | 0.7101 |
| **Uniform Random (B0)** | 204.00 [176.00, 238.00] | 233.98 [210.91, 255.83] | 0.07 | 0.29 | 0.5026 | 0.6014 |
| **Durability-Contract Guided (DCG)** | 289.00 [210.00, 301.00] | 259.65 [241.81, 277.48] | 0.00 | 0.00 | 0.5390 | 0.5563 |
| **State-Representative Random (R2)** | 261.00 [251.00, 273.00] | 271.70 [263.09, 279.68] | 0.00 | 0.00 | 0.5034 | 0.5361 |
| **0%-Retention-First Random (R1)** | 266.00 [255.00, 278.00] | 274.93 [266.09, 283.32] | 0.00 | 0.00 | 0.4981 | 0.5305 |
| **BARRIER-CKPT (all strategies)** | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.00 | 0.0000 | 0.0000 |

For the first failure anywhere in the workload, results are mixed across both co-equal estimands: on `k1_failure_mean`—the current primary estimand (adopted in commit `597afe6` after correcting B0 mean-vs-median aggregation in `v1.1.2`/`f9202df`; prior to `597afe6`, `analysis/paired_stats.py` used single-draw `k1_single` as primary)—DCG-PR/R2 has 19/12/0 wins/losses/ties (one-sided sign $p=0.141$, non-significant; Wilcoxon $p=0.00108$), and co-equally on `k1_single` DCG-PR/R2 has 23/8/0 (one-sided sign $p=0.00534$). DCG-PR's distribution is bimodal (15 seeds at pick $\le 3$, 16 seeds at picks 246–337, none in between), yielding median/mean $k_1 = 246.00/156.90$, while `sync-boundary (B6)` outperforms `DCG-PR` on both median and mean (`74.00/95.48`). Note that `inspectCheckpointRecovery` (`internal/exp/runner.go:704,714,772`) checks structural readability of a visible checkpoint containing a manifest pointer rather than verifying that an acknowledged checkpoint exists or matches a logical snapshot. DCG underperforms B0 on both the median (289.00 vs. 204.00) and mean (259.65 vs. 233.98). Also note that inserting a barrier in `#5825` and Checkpoint shifts subsequent event IDs and candidate universe sizes (`#5825`: 17,724 vs. 18,492; Checkpoint: 18,684 vs. 19,068) and `candidate.go:73` seeds partial-retention draws from event IDs, so A/B comparisons are workload-seed-matched rather than matched-site persistence draws.

---

## 11. Universe-Scaling Evaluation on MUT-5 (~300 to ~3,000 Candidates)

To evaluate whether durability-contract priors maintain their efficiency as workload size and candidate universe size scale, we evaluated `MUT-5` (single WAL sync drop) across 4 workload operations levels ($\{120, 300, 600, 1200\}$ ops) and 8 seeds ($\{42, 100, 200, 300, 400, 500, 600, 700\}$). R1 and R2 use their per-seed rounded shuffle medians; B0 uses the unrounded median of 100 shuffles (half positions are retained).

| Workload Operations | Mean Universe Size | DCG ($k_1$ Mean / Med) | R2 ($k_1$ Mean / Med) | R1 ($k_1$ Mean / Med) | B0 ($k_1$ Mean / Med) | B2 LIFO ($k_1$ Mean / Med) | Mean Plan+Rank Time | Mean Explore Time |
|---|---|---|---|---|---|---|---|---|
| **120 ops** | 337.5 | **1.00** / **1.00** | 12.00 / 12.00 | 12.12 / 12.50 | 26.62 / 27.00 | 260.50 / 264.00 | 2.8 ms | 513.5 ms |
| **300 ops** | 767.2 | **1.00** / **1.00** | 23.38 / 23.50 | 30.25 / 30.00 | 56.12 / 54.25 | 690.25 / 691.00 | 3.5 ms | 1,172.0 ms |
| **600 ops** | 1,505.0 | **1.00** / **1.00** | 41.50 / 41.00 | 53.12 / 52.50 | 116.44 / 115.50 | 1,428.00 / 1,425.00 | 6.5 ms | 2,953.0 ms |
| **1,200 ops** | 2,958.0 | **1.00** / **1.00** | 80.62 / 81.50 | 109.75 / 109.00 | 220.62 / 213.00 | 2,881.00 / 2,881.00 | 12.2 ms | 8,798.5 ms |

### Key Findings:
1. **Invariant Measured Discovery Position:** DCG achieves $k_1 = 1.00$ at all four evaluated operation counts, over candidate universes ranging from approximately 338 to 2,958 states. This finite range does not establish asymptotic complexity.
2. **Increasing Baseline Budgets:** Over the same range, B0's mean of per-seed shuffle medians increases from 26.62 to 220.62, LIFO (B2) from 260.50 to 2,881.00, and R2 from 12.00 to 80.62. Four scale points are insufficient to identify a general growth law.
3. **Measured Planning Cost:** Mean graph-construction and ranking time increases from 2.8 ms at 120 operations to 12.2 ms (max 18.0 ms) at 1,200 operations, while mean exploration time increases from 513.5 ms to 8,798.5 ms.

---

## 12. Multi-Shape Null-Control Verification (108 Runs, No Observed Failures)

To establish that the testing framework and consistency oracles do not produce false alarms under diverse workload topologies, an extended null-control suite was evaluated across 12 distinct workload shapes and 9 seeds ($42, 100, 200, 300, 400, 500, 600, 700, 800$) under `MUT-0` at 0%/100% retention policies (108 runs total, exploring over 50,000 individual crash states):

| Shape ID | Operations | Key Count | Value Bytes | Sync Every | Flush Every | Compact At | Runs | Violations | Open Errors | Panics | Hangs |
|---|---|---|---|---|---|---|---|---|---|---|---|
| **1** | 80 | 8 | 32 B | 4 | 25 | 0 | 9 | 0 | 0 | 0 | 0 |
| **2** | 80 | 16 | 64 B | 8 | 40 | 0 | 9 | 0 | 0 | 0 | 0 |
| **3** | 120 | 8 | 128 B | 4 | 25 | 0 | 9 | 0 | 0 | 0 | 0 |
| **4** | 120 | 32 | 64 B | 8 | 40 | 0 | 9 | 0 | 0 | 0 | 0 |
| **5** | 120 | 16 | 256 B | 12 | 60 | 0 | 9 | 0 | 0 | 0 | 0 |
| **6** | 200 | 8 | 32 B | 4 | 40 | 0 | 9 | 0 | 0 | 0 | 0 |
| **7** | 200 | 64 | 64 B | 8 | 40 | 30 | 9 | 0 | 0 | 0 | 0 |
| **8** | 200 | 16 | 128 B | 12 | 60 | 0 | 9 | 0 | 0 | 0 | 0 |
| **9** | 300 | 8 | 32 B | 4 | 25 | 0 | 9 | 0 | 0 | 0 | 0 |
| **10** | 300 | 32 | 64 B | 8 | 40 | 0 | 9 | 0 | 0 | 0 | 0 |
| **11** | 300 | 16 | 128 B | 12 | 60 | 0 | 9 | 0 | 0 | 0 | 0 |
| **12** | 300 | 64 | 256 B | 12 | 60 | 60 | 9 | 0 | 0 | 0 | 0 |
| **Total** | — | — | — | — | — | — | **108** | **0** | **0** | **0** | **0** |

Across all 108 runs, no consistency violations, open errors, panics, or hangs were observed. This is a descriptive result for the 12 fixed workload shapes, nine seeds, and endpoint retention policies that were evaluated. Runs share workload construction and crash candidates within a trace are dependent, so these observations do not support an independent-trial confidence bound on a population false-alarm probability. The result is also scoped to non-ingest workloads under 0%/100% retention; §9, §10, and §13 show that 50% partial retention and Direct (non-flushable) `db.Ingest` exercise additional failure mechanisms.

---

## 13. Pebble Subsystem Crash-Consistency Audit and Empirical Evaluation (MUT-0)

To examine whether selected Pebble subsystems that perform multi-file and directory-marker mutations exhibit crash-consistency vulnerabilities under unfaulted execution (`MUT-0`), we conducted a targeted source audit and empirical discovery campaign across ingestion, format ratcheting, and checkpoints in Pebble `v2.1.7`:

### 13.1 Source-Level Audit of Pebble v2.1.7 Subsystems

1. **External SSTable Ingestion (`ingest.go` & `objstorageprovider`):**
   - Entry point: `db.Ingest(paths)` (`ingest.go:1111`) delegates to `d.ingest` (`ingest.go:1423–1783`).
   - External SSTables in staging are hard-linked into the DB data directory via `ingestLinkLocal` (`ingest.go:1477`, `objstorageprovider/provider.go:436`).
   - **Crucial Directory Sync Barrier (`ingest.go:1490`):** `d.objProvider.Sync()` unconditionally executes `p.fsDir.Sync()` (`objstorageprovider/vfs.go:100`), persisting all newly linked table directory entries. This occurs **before** sequence number allocation (`d.commit.AllocateSeqNum` at line 1703) and before branching into direct (non-flushable) vs. flushable ingestion paths.
   - **Direct (non-flushable) Ingestion (No Memtable Overlap, `ingest.go:1582`):** Direct (non-flushable) ingest commits atomically by logging a `VersionEdit` to the MANIFEST and syncing the file: `vs.manifestFile.Sync()` at `version_set.go:649`. WAL is not written.
   - **Flushable Ingestion (Memtable Overlap Exists, `ingest.go:1641`):** Calls `d.handleIngestAsFlushable` (`ingest.go:1338–1408`), encodes `InternalKeyKindIngestSST` in batch `b`, rotates the WAL (`ingest.go:1361`), and synchronously fsyncs the WAL via `d.commit.directWrite(b)` at `commit.go:289` (`ingest.go:1367`). No `VersionEdit` is written to the MANIFEST during the ingest call; MANIFEST publication is deferred until the memtable flush queue drains.

2. **Live Format-Major-Version Ratcheting (`format_major_version.go`):**
   - `d.RatchetFormatMajorVersion` (`format_major_version.go:436–480`) acquires `d.mu.Lock()` and executes migrations sequentially via `formatMajorVersionMigrations[nextVers]`.
   - Each migration calls `d.finalizeFormatVersUpgrade` (`format_major_version.go:486`), which invokes `d.writeFormatVersionMarker` (`line 500`), delegating to `atomicfs.Marker.Move` (`vfs/atomicfs/marker.go:189`).
   - **Zero MANIFEST Logging:** Neither `RatchetFormatMajorVersion` nor `finalizeFormatVersUpgrade` writes any `VersionEdit` to the MANIFEST. Active format versions are strictly decoupled from the MANIFEST log.
   - **Synchronous Directory Sync:** Directory synchronization occurs immediately and synchronously inside `atomicfs.Marker.Move` (`a.dirFD.Sync()` at `marker.go:227`).

3. **AtomicFS Marker Dynamics under Partial Retention (`vfs/atomicfs/marker.go`, `vfs/mem_fs.go`):**
   - Inside `atomicfs.Marker.Move` (`marker.go:189–240`), the file mutation sequence is: `fs.Create(newMarker)` -> `f.Close()` -> `fs.Remove(oldMarker)` -> `dirFD.Sync()`.
   - In `vfs/mem_fs.go:694–711` (`memNode.CrashClone`), directory cloning initializes `newNode.children = maps.Clone(f.syncedChildren)`. The unsynced data retention loop is purely additive over `f.children`.
   - Consequently, an unsynced `fs.Remove` **cannot** delete `oldMarker` from `syncedChildren`. Under this project's partial-retention model (`deterministicPartialClone`), which defines a sorted entry-and-4KB-block Bernoulli partial-retention model (whose marginal retention rates are checked in `TestDeterministicPartialCloneStatisticalFidelity`) rather than calling Pebble's raw `MemFS.CrashClone`, `oldMarker` is preserved **100% of the time**, while `newMarker` is preserved with 50% probability. There is a 0% probability that both markers are lost.
   - In `scanForMarker` (`marker.go:77–104`), `LocateMarker` deterministically selects the marker with the largest valid iteration index (`iter`), scheduling older iterations for cleanup via `RemoveObsolete` on startup.

4. **Checkpoint Subsystem Durability Invariants (`checkpoint.go`):**
   - Tracing `d.Checkpoint` (`checkpoint.go:144–455`) and `d.writeCheckpointManifest` (`checkpoint.go:509–601`), the destination directory `destDir` is synced via atomic marker `Move` calls (which sync the directory internally) at `287` and `596` (following `dst.Sync()` at `586`) and an explicit `dir.Sync()` at `448`:
     - **Sync #1 (`checkpoint.go:287`):** Inside `versionMarker.Move`, durably persisting `OPTIONS` and `marker.format-version`.
     - **Sync #2 (`checkpoint.go:448`):** Explicit `dir.Sync()`, durably persisting WAL files.
     - **Sync #3 (`checkpoint.go:596`):** Inside `manifestMarker.Move` (within `writeCheckpointManifest`), durably persisting all SSTable hard links, `MANIFEST`, and `marker.manifest`.
   - Before Sync #2, the new manifest marker is not guaranteed durable. At 0% retention it is absent, while partial retention can preserve the marker without its referenced MANIFEST or SSTable and produce `open_error`, as evaluated in §10. An unsynced checkpoint must therefore not be described as uniformly absent or safely reopenable.

### 13.2 Workload Generator and Oracle Extensions

To exercise these subsystems during crash testing:
- **Workload Planning & Staging (`internal/workload/workload.go`):**
  - Added `IngestEvery int` and `RatchetAt int` to `workload.Config`. When zero, baseline workload execution and random number streams are 100% bit-for-bit invariant.
  - Ingestion staging: SSTables are constructed inside `"ingest_staging"` on the target VFS using `sstable.NewWriter`, verified for strict key ordering, synced (`w.Close()`), and directory synced before calling `db.Ingest`. For multi-file ingests, SSTables are constructed with mutually disjoint, non-overlapping key bounds (`max(SSTable_1) < min(SSTable_2)`).
  - Version ratcheting: opens database at `pebble.FormatMinSupported` and transitions to `pebble.FormatNewest` at operation `RatchetAt`.
- **Trace & Oracle Integration (`internal/trace/schema.go`, `internal/history/history.go`, `internal/oracle/oracle.go`):**
  - Integrated `"ingest"` as a mutating, synchronous operation (`Mutating: true`, `Sync: true`). All mutations within ingested SSTables are recorded in `history.Entry.Mutations`.
  - The prefix oracle enforces that acknowledged ingested operations advance the durability lower bound (`lower = len(states) - 1`), verifying that recovered database states never drop acknowledged ingested keys.

### 13.3 Systematic Unfaulted Discovery Results (results/subsystem_discovery.csv)

The dedicated discovery test `TestSubsystemDiscovery` (`internal/exp/subsystem_discovery_test.go`) evaluated Workloads A, B, and C under `MUT-0` across seeds `42, 100, 777` with retention policies `[0, 50, 100]` (5,424 candidate states evaluated):

| Workload | Seed | Operations | IngestEvery | RatchetAt | CheckpointAt | MaxManifestSize | Policies | Universe | Violations | Durably Committed | Prefix Violations | Open Errors | Panics | Hangs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| **Workload A (Ingestion)** | 42 | 80 | 25 | 0 | 0 | 0 | [0 50 100] | 576 | 15 | 0 | 15 | 0 | 0 | 0 |
| **Workload A (Ingestion)** | 100 | 80 | 25 | 0 | 0 | 0 | [0 50 100] | 621 | 0 | 0 | 0 | 2 | 0 | 0 |
| **Workload A (Ingestion)** | 777 | 80 | 25 | 0 | 0 | 0 | [0 50 100] | 567 | 25 | 0 | 25 | 1 | 0 | 0 |
| **Workload B (Ratchet)** | 42 | 80 | 0 | 50 | 0 | 0 | [0 50 100] | 462 | 0 | 0 | 0 | 0 | 0 | 0 |
| **Workload B (Ratchet)** | 100 | 80 | 0 | 50 | 0 | 0 | [0 50 100] | 465 | 0 | 0 | 0 | 2 | 0 | 0 |
| **Workload B (Ratchet)** | 777 | 80 | 0 | 50 | 0 | 0 | [0 50 100] | 405 | 0 | 0 | 0 | 1 | 0 | 0 |
| **Workload C (Combined)** | 42 | 80 | 30 | 40 | 60 | 1 | [0 50 100] | 801 | 0 | 0 | 0 | 5 | 0 | 0 |
| **Workload C (Combined)** | 100 | 80 | 30 | 40 | 60 | 1 | [0 50 100] | 765 | 0 | 0 | 0 | 7 | 0 | 0 |
| **Workload C (Combined)** | 777 | 80 | 30 | 40 | 60 | 1 | [0 50 100] | 762 | 0 | 0 | 0 | 3 | 0 | 0 |

### 13.4 Empirical Verification and Recovery Hazard Summary

1. **No `durably_committed` Rule Diagnoses (`0` `durably_committed` diagnoses, `0` panics):** Across all 5,424 evaluated states in Workloads A, B, and C under `MUT-0` (excluding the 21 `open_error` states from key-value checks), there were `0` `durably_committed` rule diagnoses and `0` recovery panics (`durably_committed` is an exclusive oracle diagnostic rule—`prefix` takes precedence when a later `NoSync` key survives alongside a lost synced key).
2. **Cross-Channel Commit-Order Hole on Direct (non-flushable) `Ingest` (`40` `prefix` violations across Seeds 42 and 777):** When `db.Ingest` takes the non-overlapping shortcut (`asFlushable = false`), Pebble allocates a global sequence number $s_2 > s_1$ (`ingest.go:1703`) and syncs `MANIFEST` (`version_set.go:649`) without syncing the active `.log` WAL containing preceding `NoSync` writes at sequence number $s_1 < s_2$. Upon a 0%-retention crash, $s_2$ survives via `MANIFEST` while $s_1 < s_2$ is lost from the unsynced `WAL`, creating a cross-channel sequence-number hole (whereas overlapping Flushable Ingest syncs the shared `WAL` via `commit.directWrite` at `commit.go:289` and preserves strict prefix order).
3. **Workload B (Live Format Ratcheting):** Zero violations, zero database corruptions. Coexisting format version markers under 50% partial retention are resolved deterministically by `atomicfs.LocateMarker` selecting the highest iteration index. The 3 `open_error` states under 50% retention (Seed 42: 0, Seed 100: 2, Seed 777: 1) occur exclusively during initial database creation: because `pebble.Open("db", opts)` is executed while the VFS recorder is active, initial database creation writes `"db/MANIFEST-000001"` and `"db/marker.manifest.000001"` prior to the initial directory sync on `"db"`. In Workload B, all 3 `open_error` states occur at those initial `pebble.Open("db")` cutoffs before operation 1; `RatchetFormatMajorVersion` at operation 50 causes **0** open errors and **0** violations.
4. **Workload C (Combined Lifecycle Stress):** Open errors under 50% retention (15 total: 5 on Seed 42, 7 on Seed 100, 3 on Seed 777): 3 occur during initial database creation of `MANIFEST-000001` before client op 1 (2 on Seed 100, 1 on Seed 777) and 12 occur during mid-workload manifest rotation and checkpointing (5 on Seed 42, 5 on Seed 100, 2 on Seed 777) prior to directory sync. All 0% and 100% retention cutoffs recovered cleanly with zero errors.
5. **Verdict:** Across all 5,424 candidate states in Workloads A, B, and C under `MUT-0`, Pebble v2.1.7 exhibits `0` `durably_committed` rule diagnoses and `0` recovery panics, while two behaviors surfaced under `MUT-0`: (1) an **input-dependent cross-channel `prefix` ordering divergence** during non-overlapping Direct (non-flushable) `db.Ingest` (`40` prefix violations in Workload A, analyzed across 32 seeds in §13.5), and (2) **50%-retention intra-operation directory races (`open_error`)** when a crash occurs inside the multi-entry window between `MANIFEST-*`/`.sst` creation and `dirFD.Sync()` (21 total open errors: 9 during initial DB creation before op 1 and 12 during mid-workload rotation/checkpointing).

### 13.5 Direct (non-flushable) db.Ingest 32-Seed Case Study and Barrier Intervention (BARRIER-INGEST)

#### 13.5.1 Architectural Root Cause: Cross-Channel Sequence-Number Hole

During our subsystem audit (§13.1), we identified that Pebble v2.1.7 implements two distinct execution branches for `db.Ingest(paths)`:
1. **Flushable Ingest (`asFlushable = true`):** When ingested table key bounds overlap with keys currently residing in the unflushed memtable queue (`mem != nil`), Pebble routes ingestion through `handleIngestAsFlushable` (`ingest.go:1338–1408`). It inserts a flushable ingest marker into the memtable queue, rotates the WAL, and synchronously flushes the WAL via `commit.directWrite` (`commit.go:289`). The write-ahead log persists all preceding user mutations up to the current sequence number before the ingest completes.
2. **Direct (non-flushable) Ingest (`asFlushable = false`):** When ingested tables are mutually disjoint from active memtable keys, Pebble executes an optimized direct (non-flushable) shortcut. In `ingest.go:1703`, Pebble calls `d.commit.AllocateSeqNum` to allocate sequence number $s_2 > s_1$ for the ingested table, links the table into L0 or a lower level such as L6, and persists a `VersionEdit` by fsyncing the `MANIFEST` (`vs.manifestFile.Sync()` at `version_set.go:649`). Critically, **direct (non-flushable) ingest bypasses the WAL entirely**.

If preceding client writes were issued without an explicit synchronous barrier (`NoSync`, sequence $s_1 < s_2$), those writes remain buffered in dirty VFS memory for the active `.log` WAL file. When a crash occurs at 0% or 50% retention:
- The MANIFEST survives because it was explicitly fsynced during `db.Ingest`, making table $s_2$ durably visible upon recovery.
- The unpersisted dirty WAL buffer containing writes at $s_1$ is discarded by the crash clone.
- Upon restart, Pebble loads the MANIFEST, incorporates table $s_2$, replays whatever prefix survived in the WAL, and exposes state containing $s_2$ but missing $s_1$.

Because $s_1 < s_2$, client history recorded $s_1$ prior to $s_2$. Exposing $s_2$ without $s_1$ violates **Prefix Consistency** ($S \notin [S_{\text{lower}}, S_{\text{upper}}]$ in the prefix oracle). Note that because the client never issued an fsync on $s_1$, durability contract bounds allow rollback of $s_1$ *if and only if* subsequent states are also rolled back. Committing $s_2$ via the MANIFEST channel while dropping $s_1$ on the WAL channel creates an unrecoverable cross-channel commit-order hole.

We explicitly contextualize this divergence relative to durability models: neither Pebble's nor RocksDB's documented contract guarantees WAL flushing for non-overlapping direct ingest of unsynced `NoSync` writes, and under a per-operation synced-only durability oracle, dropping $s_1$ while retaining $s_2$ is permissible. Under the global sequence-prefix model used by RocksDB's lost-buffered-write recovery test [14] and by CraConTest, however, retaining $s_2$ while losing $s_1 < s_2$ is a prefix violation. Direct (non-flushable) `db.Ingest` therefore exposes a **cross-channel ordering divergence under a global prefix oracle (not a Pebble durability bug under Pebble's synced-only contract)**.

#### 13.5.2 Barrier Intervention: BARRIER-INGEST via Pre-Ingest WAL Sync

To test the hypothesized cross-channel ordering mechanism, we introduced **BARRIER-INGEST**.
Prior to invoking `db.Ingest`, the storage engine or application flushes the active write-ahead log. In Pebble's public API, this is achieved cleanly via:
```go
db.LogData(nil, pebble.Sync)
```
`db.LogData(nil, pebble.Sync)` writes a zero-byte sync record to the active WAL and invokes `commit.directWrite` with `pebble.Sync`, forcing an immediate `SyncData()` on the active WAL file before `db.Ingest` allocates sequence numbers or fsyncs the MANIFEST.

At `v1.1.3-evaluation-freeze` (`0c79236b1982`), fault-wrapped synced mutations wait for WAL-write notification before `OpEnd`. `FlushBegin` waits for pending manifest cleanup even inside ingest; primary manifest removals are exempt from the ingest hold. Other cleanup gates exclude some mid-ingest states. Two 100 µs polling backoffs and two 2 ms settling delays are preserved for trace-timing parity. See [architecture](architecture.md) for the synchronization protocol. Repeated-run tests do not establish schedule independence.

#### 13.5.3 32-Seed Empirical Evaluation (results/casestudy_ingest_summary.csv)

We evaluated 32 canonical seeds (`seed = 1..32`, 25 ops, `SyncEvery: 4, FlushEvery: 12, IngestEvery: 5, ValueSize: 64`) under both `MUT-0` (`BarrierIngest: false`) and `BARRIER-INGEST` (`BarrierIngest: true`) across 11 ranking strategies under endpoint retention policies `[0, 100]` (evaluating candidate crash states in `results/casestudy_ingest_per_seed.csv` and `results/casestudy_ingest_summary.csv`):

| Fault Condition | Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ P10 | $k_1$ P90 | $S_{25}$ Mean | $S_{100}$ Mean | $B_{\text{full}}$ Mean | AUC (Failures) | AUC (Bugs) |
|---|---|---|---|---|---|---|---|---|---|---|
| **MUT-0 (Unpatched)** | **DCG-PR** | **1.00** [1.00, 1.00] | **2.18** [1.00, 3.60] | **1.00** | **5.00** | **2.18** | **3.32** | 323.77 | 0.4928 | **0.7405** |
| **MUT-0 (Unpatched)** | **DCG** | **1.00** [1.00, 1.00] | **2.18** [1.00, 3.60] | 1.00 | 5.00 | 2.18 | 3.32 | 323.77 | 0.4928 | **0.7405** |
| **MUT-0 (Unpatched)** | Uniform Random (B0) | 23.50 [19.00, 28.00] | 34.32 [28.96, 39.92] | 3.00 | 84.00 | 0.77 | 2.74 | 272.57 | 0.4982 | 0.6507 |
| **MUT-0 (Unpatched)** | State-Representative Random (R2) | 22.00 [19.00, 27.00] | 27.00 [23.56, 30.64] | 4.00 | 58.10 | 0.73 | 2.81 | 301.02 | 0.4957 | 0.6729 |
| **MUT-0 (Unpatched)** | 0%-Retention Random (R1) | 22.00 [18.00, 26.00] | 30.46 [25.91, 34.72] | 4.00 | 70.00 | 0.77 | 2.52 | 301.81 | 0.5010 | 0.6678 |
| **MUT-0 (Unpatched)** | DCG Flag-Only (Ablation) | 1.00 [1.00, 1.00] | 6.90 [2.20, 13.20] | 1.00 | 25.00 | 1.75 | 3.41 | 301.83 | 0.5229 | 0.7434 |
| **MUT-0 (Unpatched)** | sync-boundary (B6) | 81.00 [52.00, 90.00] | 80.18 [59.96, 100.40] | 24.00 | 152.00 | 0.45 | 1.91 | 302.45 | 0.3650 | 0.5319 |
| **BARRIER-INGEST** | **All Strategies** | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.0000 | 0.0000 |

Note: `BARRIER-INGEST` recorded **0 observed prefix violations** across 32 seeds ($S_{25}=0.00, S_{100}=0.00$).

Note the AUC trade-off: `DCG`/`DCG-PR` achieves strong distinct-bug AUC (`0.7405` vs. `B0` `0.6507`) while deferring redundant failing cutoffs (Tier 3) yields slightly lower raw failure AUC (`0.4928` vs. `B0` `0.4982` and `DCG-FlagOnly` `0.5229`).

#### 13.5.4 Findings & Analysis
1. **Observed Elimination Under the Barrier Intervention:** No prefix consistency violations were observed with `BARRIER-INGEST` across the 32 evaluated seeds ($S_{25}=0.00, S_{100}=0.00$), compared with 276 failures across 22 seeds without it. This controlled result supports the WAL/MANIFEST ordering mechanism within the evaluated workload and crash model; it does not prove uniqueness of the mechanism outside that scope.
2. **Seed Overlap Dynamics:** Under endpoint (`0%/100%`) retention, **22 of 32 seeds** exhibit prefix violations (276 total failures; `casestudy_ingest_test.go` detects non-flushable ingestion without inspecting destination level, 66 of 276 violations across 7 seeds preceded any L0-specific direct placement, and 4 of the 10 zero-failure seeds `3, 5, 8, 26` still had direct placements—non-failure depends on whether an unsynced `NoSync` WAL write precedes a direct ingest before the next WAL sync) while **0 of 32 seeds** fail under `BARRIER-INGEST`.
3. **Ranking Result:** Under `MUT-0`, `DCG` and `DCG-PR` (which are identical under 0%/100% retention) achieve median/mean $k_1 = 1.00/2.18$, compared with R2 22.00/27.00 and corrected B0 23.50/34.32. The one-sided paired DCG/R2 comparison is 22/0/0 (one-sided sign $p=2.38\times 10^{-7}$, exact DP Wilcoxon $p=2.38\times 10^{-7}$) on both single-draw `k1_single` and expected-rank `k1_failure_mean`.

---

## 14. Multi-Distribution Workload Diversity Evaluation

### 14.1 Motivation & Workload Presets

Real-world storage systems encounter workloads with radically divergent access patterns, key contention profiles, and mutation-to-sync ratios. To evaluate whether graph-guided crash testing generalizes beyond standard uniform key-value distributions without overfitting, we designed and implemented 5 distinct workload presets in `internal/workload/workload.go` (exposed via `-preset`):

1. **`ycsb-a` (Update-Heavy):** 50% update (`set`), 50% point read (`get`) over 8 hot keys (`keyCount = 8`) with periodic sync/flush. Simulates high-write transactional key-value serving.
2. **`ycsb-b` (Read-Predominant):** 75% point read (`get`), 25% update (`set`, 3 reads per write operation via `i%4 == 3`, adapted from YCSB-B for 25-operation traces so multiple sync cycles occur per run) over 12 keys (`keyCount = 12`) with periodic sync/flush. Tests sparse write persistence within dense read sequences.
3. **`ycsb-f` (Read-Modify-Write Transactions):** 50% standalone point read (`get`, even steps) and 50% read-modify-write two-key atomic batch transaction (odd steps: reading 2 keys via `Get` and updating 2 distinct keys atomically via `Batch`) over 8 keys (`keyCount = 8`) with periodic sync/flush. Tests batch commit atomicity and multi-key durability horizons.
4. **`overwrite-heavy` (Deep Version Chains):** 100% overwrite (`set`) across 4 hot keys (`keyCount = 4`), driving deep per-key version chains and frequent memtable flush pressure.
5. **`delete-heavy` (Tombstone & Lifecycle Stress):** Equal 1/3 cycling (`i%3`) of point `set`, point `delete`, and `range_delete` (`DeleteRange`) over 8 keys (`keyCount = 8`) with periodic checkpoints (`checkpointAt = 10`). Exercises range tombstones and directory hard-linking. (In 25-operation traces with `checkpointAt = 10`, the second checkpoint at op 24 attempts to reuse the existing `checkpoint` directory and returns a deterministic `file already exists` error; this behavior is preserved under the `v1.1.3-evaluation-freeze` dataset.)

### 14.2 Multi-Fault Evaluation Matrix

Across all 5 presets, we evaluated 16 canonical workload seeds (`seed = 1..16`, 25 ops) across 4 fault models representing both dense and sparse failure distributions:
- `MUT-0`: Unfaulted control (null hypothesis baseline).
- `MUT-1`: All WAL syncs suppressed (dense WAL fault).
- `MUT-5`: Single $k$-th WAL sync dropped ($k=1$, sparse WAL fault).
- `MUT-9`: Single $k$-th directory sync dropped ($k=1$, parent directory entry fault).

Evaluated strategies: `DCG`, `DCG-PR`, `R2`, `Sync-Boundary (B6)`, and `Uniform Random (B0)`. The summary is committed in `results/workload_diversity_summary.csv` and unaggregated data in `results/workload_diversity_per_seed.csv`.

### 14.3 Empirical Summary Table ($k_1$ Mean [95% CI] and $S_{25}$ Mean)

| Workload Preset | Fault Model | Density | DCG $k_1$ Mean [95% CI] | DCG-PR $k_1$ Mean | R2 $k_1$ Mean | B0 $k_1$ Mean | DCG $S_{25}$ | R2 $S_{25}$ | B0 $S_{25}$ |
|---|---|---|---|---|---|---|---|---|---|
| **ycsb-a** | MUT-0 | 0.0% | **0.00** [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **ycsb-a** | MUT-1 | 17.8% | **1.00** [1.00, 1.00] | 1.00 | 2.50 | 5.94 | **11.38** | 10.72 | 3.81 |
| **ycsb-a** | MUT-5 | 2.0% | **1.00** [1.00, 1.00] | 1.00 | 8.27 | 27.11 | **2.00** | **2.00** | 0.66 |
| **ycsb-a** | MUT-9 | 25.9% | **1.00** [1.00, 1.00] | 1.00 | 2.22 | 3.90 | **11.62** | 11.45 | 3.65 |
| **ycsb-b** | MUT-0 | 0.0% | **0.00** [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **ycsb-b** | MUT-1 | 10.0% | **1.00** [1.00, 1.00] | 1.00 | 3.29 | 9.24 | **7.00** | **7.00** | 2.27 |
| **ycsb-b** | MUT-5 | 0.0% | **0.00** [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **ycsb-b** | MUT-9 | 14.4% | **1.00** [1.00, 1.00] | 1.00 | 3.45 | 6.86 | **7.00** | 6.42 | 2.58 |
| **ycsb-f** | MUT-0 | 0.0% | **0.00** [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **ycsb-f** | MUT-1 | 17.5% | **1.00** [1.00, 1.00] | 1.00 | 1.96 | 5.49 | **13.00** | **13.00** | 4.00 |
| **ycsb-f** | MUT-5 | 1.6% | **1.00** [1.00, 1.00] | 1.00 | 8.49 | 39.71 | **2.00** | **2.00** | 0.44 |
| **ycsb-f** | MUT-9 | 28.3% | **1.00** [1.00, 1.00] | 1.00 | 1.82 | 3.59 | **13.00** | **13.00** | 4.04 |
| **overwrite-heavy** | MUT-0 | 0.0% | **0.00** [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **overwrite-heavy** | MUT-1 | 23.3% | **1.00** [1.00, 1.00] | 1.00 | 1.75 | 4.00 | **17.00** | 14.21 | 4.96 |
| **overwrite-heavy** | MUT-5 | 3.8% | **1.00** [1.00, 1.00] | 1.00 | 9.40 | 22.99 | **2.00** | 1.84 | 0.75 |
| **overwrite-heavy** | MUT-9 | 33.5% | **1.00** [1.00, 1.00] | 1.00 | 1.69 | 2.84 | **16.00** | 14.77 | 3.90 |
| **delete-heavy** | MUT-0 | 0.0% | **0.00** [0.00, 0.00] | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| **delete-heavy** | MUT-1 | 15.7% | **3.00** [3.00, 3.00] | 3.00 | 2.37 | 6.82 | **16.19** | 10.27 | 3.53 |
| **delete-heavy** | MUT-5 | 1.6% | **20.54** [8.61, 32.47] | 20.54 | 35.59 | 57.16 | **1.08** | 0.75 | 0.38 |
| **delete-heavy** | MUT-9 | 8.7% | **1.00** [1.00, 1.00] | 1.00 | 4.44 | 10.88 | **7.44** | 5.19 | 1.74 |

### 14.4 Key Insights & Generalization Summary

1. **Null-Control Observation:** Across all 16 seeds for all five presets under unfaulted `MUT-0` (80 complete workload trials), CraConTest observed no failures. This result is limited to the evaluated presets, seeds, and endpoint retention policies.
2. **Lower Candidate Cost on Sparse Faults:** `DCG` records mean $k_1=1.00$ versus R2/B0 $8.49/39.71$ on `ycsb-f/MUT-5`, $9.40/22.99$ on `overwrite-heavy/MUT-5`, and $8.27/27.11$ on `ycsb-a/MUT-5`. These are candidate-count ratios on known settings, not wall-clock speedups or blind generalization.
3. **Delete-Heavy Dynamics & Equivalence Representation:** On `delete-heavy`, `DCG` records mean $k_1=3.00$ on `MUT-1` versus R2 2.37 and B0 6.82, while increasing $S_{25}$ from R2/B0 10.27/3.53 to 16.19. On `MUT-5`, DCG 20.54 compares with R2 35.59 and B0 57.16; on `MUT-9`, DCG 1.00 compares with R2 4.44 and B0 10.88, with $S_{25}$ 7.44 versus 5.19/1.74.
   - *Systems Mechanism for $k_1 = 3.00$ on `MUT-1`:* When early synced `Delete` or `DeleteRange` operations target keys that are not yet present in the committed lower-bound state $S_L$, rolling back those tombstones on crash leaves the recovered key-value state identical to $S_L$ (a logical no-op in key-value state space); thus the first two flagged `StateKey` representatives recover to a legal state and the third flagged representative ($k_1 = 3.00$) is the first observable key-value violation.
4. **Robustness on Sparse Invariant Presets (`ycsb-b`):** Under `ycsb-b/MUT-5`, read operations dominate so heavily that the $k=1$ WAL sync drop never intersects an unpersisted acknowledged write before shutdown, yielding a true negative 0.0% density. `DCG` correctly yields $k_1 = 0.00$ without false alarms.
5. **Early-Budget State Coverage ($S_{25}$) & Empirical Generalization:** Across the 14 failing preset × fault settings (`ycsb-b/MUT-5` has 0 failures across all 16 seeds, leaving 14 failing settings), `DCG` has lower mean $k_1$ than B0 on **14/14** and R2 on **13/14**, with a **16/16 seed-level loss** on `delete-heavy/MUT-1` (`0/16/0` vs. `R2`, mean $k_1 = 3.00$ vs. `2.37`, reverse one-sided sign $p = 1.53\times 10^{-5}$; note also the 0.01 rounding difference on `delete-heavy/MUT-9` `R2`: `4.44` in the summary CSV vs. `4.45` in `paired_stats.py` averaged from 2-decimal per-seed means). DCG $S_{25}$ matches or exceeds R2 on all 14 settings, strictly higher on 9 and tied on 5. Because these traces use 25 operations, $B=25$ approaches the full equivalence-class universe for several presets.

---

## 15. Related Work and Scope Limitations

### 15.1 Positioning Against Prior Crash-Consistency Testing Systems

**Torturing Databases** (Zheng et al., OSDI '14) pioneered transactional database crash testing using software-defined storage wrappers to simulate power cuts and fsync omissions, uncovering silent data loss and corruption across major database engines [1]. CraConTest builds upon this empirical foundation with trace-derived POSIX contract features and dependency-guided prioritization.

**ALICE** (OSDI '14) introduced application-level crash-consistency testing under file-system persistence models and showed that applications can rely on incorrect ordering and atomicity assumptions [2]. CraConTest focuses on ranking candidates from a recorded VFS trace rather than enumerating all modeled reorderings.

**Ferrite** (ASPLOS '16) formalized file-system crash-consistency models and checked application guarantees against permitted reorderings [3]. CraConTest uses a narrower VFS-level persistence model to construct contract indicators from application traces.

**CrashMonkey/B3** (OSDI '18) combines bounded workload generation with record-and-replay crash testing for file systems [4]. Its workloads are structured POSIX-call sequences; CraConTest instead evaluates a database-level prefix and atomicity oracle over crash states reconstructed from one storage-engine trace.

**Hydra** (SOSP '19) provided an extensible fuzzing framework for finding semantic file-system bugs, including crash-consistency failures [5]. CraConTest operates above the file system and ranks crash candidates from a fixed engine trace rather than generating file-system workloads.

**Witcher** (SOSP '21) targets persistent-memory key-value stores, indices, and libraries by inferring likely ordering and atomicity conditions from data and control dependencies over stores, flushes, and fences, then validating selected states through output equivalence [6]. CraConTest operates at the POSIX VFS layer and uses explicit durability-contract features. Silhouette and C3 illustrate complementary limitations of pairwise guardian-style inference for file-system mechanisms and counting correlations [9, 11]. The 108-run CraConTest null control produced no observed failures, but this fixed, dependent sample does not estimate a population false-alarm probability; oracle validity remains contingent on the modeled contract.

**Vinter** (USENIX ATC '22) used full-system dynamic binary translation and heuristic crash-image selection to test NVM systems [7].

**Chipmunk** (EuroSys '23) generates and replays crash images for persistent-memory file systems [8]. CraConTest targets application-level database consistency above the file system.

**Silhouette** (FAST '25) uses consistency-mechanism invariants to reduce crash-state exploration in persistent-memory file systems [9].

**Pathfinder** (OOPSLA '25) constructs persistence graphs from execution traces and groups correlated update behaviors for representative crash-state reduction and DPOR model checking [10]. CraConTest's `R2` baseline uses a substantially simpler `StateKey` partition rather than reimplementing Pathfinder. `DCG` addresses the complementary problem of budgeted ordering among these internal equivalence classes by adding trace-derived contract features.

### 15.2 Evaluation Chronology and Empirical Scope Boundaries

To ensure complete methodological transparency, we explicitly document the commit chronology of all evaluation suites relative to the code freeze tag **`v1.0-dcg-pr-freeze` (`67bbe7d`)**:
- **Pre-Freeze Fault Development (`c67a44a`, 2026-11-01):** The parameterized $k$-index (`MUT-X1..X3`), stochastic probability-$p$ (`MUT-X4..X5`), and out-of-contract silent write-loss (`MUT-X6`) fault models were committed to evaluate whether the binary POSIX durability-contract flags generalize across arbitrary sync-drop indices and probabilities without re-tuning.
- **Initial Code Freeze at Tag `v1.0-dcg-pr-freeze` (`67bbe7d`, 2026-11-02):** `internal/strategy/dcg.go` and `internal/graph/features.go` were first frozen following development and calibration on Pebble `#5825` (§9) for the original chronological record of Evaluations 1–3:
  1. *Evaluation 1 (checkpoint-enabled workload, §10):* 32 seeds per arm; failure location is not isolated.
  2. *Evaluation 2 (Cross-Channel Ordering — Direct (non-flushable) `db.Ingest` Cross-Channel Prefix Hole, §13.5):* 32 seeds, `MUT-0` vs. `BARRIER-INGEST`. Evaluates input-dependent cross-channel prefix contract divergence.
  3. *Evaluation 3 (Multi-Distribution Workload Suite, §14):* 5 workload presets across 16 seeds and 4 fault models.
- **Accounting-corrected reevaluation:** `3c492bd` changed `internal/graph/features.go` and `internal/strategy/dcg.go` before `v1.1.2-evaluation-freeze` (`f9202dfca579`). The active Stage 2 CSVs identify the subsequent source `v1.1.3-evaluation-freeze` (`0c79236b1982`). Neither reevaluation is a new blind holdout; Stage 1 retains its historical oracle outcomes.

The following scope boundaries are established empirically across 32 seeds:

1. **Trace-Contract Linter Nature of DCG:** The 0%-retention indicators inspect the same missing barriers targeted by the synthetic sync-omission faults (`MUT-1..9`, `MUT-X1..X5`). First-candidate discoveries, where observed, thus reflect substantial by-construction alignment plus `StateKey` equivalence deduplication; they do not establish equivalent performance on unrelated fault classes or remove the stochastic `MUT-X4_p04` exception. `ContractFeatures` in `internal/graph/features.go` defines these indicators alongside `UnsyncedDirEntryCount`.

2. **Feature classes and candidate universes:** Equal `StateKey` values need not imply equal disk images or oracle outcomes (§7.1). Strategies share one universe within each `(seed, fault)` run; universes may differ between faults that change the trace.

3. **Where 0%-first DCG loses:** DCG has a later median first-failure position than B0 on the manifest-rotation workload (203.00 vs. 156.50) and the checkpoint-enabled workload (289.00 vs. 204.00). DCG-PR medians are 2.00 and 246.00. These workload-level results do not identify which subsystem first failed.

4. **Where DCG beats R2:** Single-resource sync-omission faults (`MUT-1..9` and parameterized/stochastic `MUT-X1..X5`) generally favor DCG on first-failure cost $k_1$ and early-budget state discovery $S_{25}$. In the revised parameterized reevaluation, DCG records 246 wins, 1 loss, and 48 ties across the 12 analyzed settings; the stochastic `MUT-X4_p04` loss is an explicit limitation. Across multi-distribution presets, DCG beats R2 on $k_1$ in 13 of 14 failing settings and matches or exceeds R2 on $S_{25}$ across all 14 settings.

5. **Ordering ablation:** The active single draws tie between DCG and DCG-FlagOnly, whereas their per-seed means differ on MUT-6. Both arms use continuous scores to select representatives; this does not establish that continuous scores are unnecessary.

6. **Negative control:** The three MUT-X6 settings give 21/38/4 single-draw wins/losses/ties. On MUT-X6_k5 DCG needs more tests on average than R2 (16.76 vs. 12.62). The one-sided tests do not establish DCG superiority or equivalence. Ties in coverage at a fixed budget are a different statistic.

7. **Ingest synchronization:** The cleanup gates and timing delays constrain the schedules represented in §13.5.2. In the measured Stage 2 source, `FlushBegin` waits for pending manifest cleanup both inside and outside ingest.

---

## 16. Claim-to-Command and Artifact Provenance Ledger

For step-by-step reproduction instructions, CLI invocations, and environment setup across Linux and Windows platforms, see the comprehensive [docs/reproduce.md](reproduce.md).

The [artifact ledger](../results/README.md#provenance-and-cross-validation-contract) identifies the source for each stage. Stage 1 curves and positions use cached historical oracle outcomes reproducible at `b636fef`. The 14 stamped Stage 2 CSVs name `v1.1.3-evaluation-freeze` (`0c79236b1982`). The in-sample report and its CSVs were exported together on Windows amd64, Go 1.27.4. Subsequent report wording does not change ranking or measurements. Use separate source worktrees for regeneration and the release checkout for statistical reproduction.

> **Platform Note:** On Windows, invoke statistical analysis commands using `python` or `py` rather than `python3` (and build with `CGO_ENABLED=0`).

| Claim | Reproduction Command | Committed Artifact |
|---|---|---|
| Stage 1 cached discovery curves | `go test -v ./internal/exp` (historical replay and offline-only commands: [runbook §2](reproduce.md#2-main-experiment-1000-operation-workload)) | `results/smoke_mut0..1/`, `results/main_mut0..4/`, `results/discovery_*.csv` |
| Stage 2 32-seed in-sample benchmark `MUT-0..9` | `go run ./cmd/cracontest benchmark -ops 120 -csv results/benchmark_summary.csv -per-seed-csv results/benchmark_per_seed.csv && python3 analysis/paired_stats.py results/benchmark_per_seed.csv "Seeded Benchmark Faults (32 seeds)" MUT-1 MUT-2 MUT-3 MUT-4 MUT-5 MUT-6 MUT-8 MUT-9` | `results/benchmark_summary.csv`, `results/benchmark_per_seed.csv` |
| Paired stats (DCG vs. R1, R2, B0, B2) | `python3 analysis/paired_stats.py results/benchmark_per_seed.csv "Seeded Benchmark Faults (32 seeds)" MUT-1 MUT-2 MUT-3 MUT-4 MUT-5 MUT-6 MUT-8 MUT-9` | — |
| Holdout `MUT-X1..X5` and out-of-contract `MUT-X6` | `go run ./cmd/cracontest benchmark -ops 120 -faults MUT-X1_k2,MUT-X1_k3,MUT-X1_k4,MUT-X1_k6,MUT-X1_k9,MUT-X2_k1,MUT-X2_k3,MUT-X2_k4,MUT-X2_k5,MUT-X3_k1,MUT-X3_k2,MUT-X3_k3,MUT-X4_p04,MUT-X5_p12,MUT-X6_k2,MUT-X6_k5,MUT-X6_k9 -csv results/holdout_summary.csv -per-seed-csv results/holdout_per_seed.csv && python3 analysis/paired_stats.py results/holdout_per_seed.csv "Holdout Faults" MUT-X1_k2 MUT-X1_k3 MUT-X1_k4 MUT-X1_k6 MUT-X1_k9 MUT-X2_k1 MUT-X2_k3 MUT-X3_k1 MUT-X3_k2 MUT-X3_k3 MUT-X4_p04 MUT-X5_p12` | `results/holdout_summary.csv`, `results/holdout_per_seed.csv` |
| Pebble `#5825` case study A/B and `dcg-pr` | `go run ./cmd/cracontest benchmark -faults MUT-0,BARRIER-5825 -max-manifest-size 1 -policies 0,50,100 -csv results/casestudy_pebble5825_summary.csv -per-seed-csv results/casestudy_pebble5825_per_seed.csv` | `results/casestudy_pebble5825_summary.csv`, `results/casestudy_pebble5825_per_seed.csv` |
| Checkpoint A/B reevaluation | `go run ./cmd/cracontest benchmark -faults MUT-0,BARRIER-CKPT -checkpoint-at 60 -policies 0,50,100 -csv results/casestudy_checkpoint_summary.csv -per-seed-csv results/casestudy_checkpoint_per_seed.csv` | `results/casestudy_checkpoint_summary.csv`, `results/casestudy_checkpoint_per_seed.csv` |
| `MUT-5` universe-scaling (`120..1200` ops) | `go test -v -count=1 -timeout 1200s -run TestScalingMUT5 ./internal/exp -update` | `results/scaling_mut5_summary.csv`, `results/scaling_mut5_per_seed.csv` |
| Multi-shape null control (`108` runs, `12` shapes) | `go test -v -count=1 -timeout 1200s -run TestNullControlMultiShape ./internal/exp -update` | `results/null_control_multishape.csv` |
| Subsystem empirical discovery (Workloads A, B, C under `MUT-0`) | `go test -v -count=1 -run TestSubsystemDiscovery ./internal/exp -update` | `results/subsystem_discovery.csv` |
| Direct (non-flushable) `db.Ingest` 32-seed benchmark | `go test -v -count=1 -run TestCaseStudyIngestBenchmark ./internal/exp -update` | `results/casestudy_ingest_summary.csv`, `results/casestudy_ingest_per_seed.csv` |
| Workload diversity benchmark 5 presets | `go test -v -count=1 -run TestWorkloadDiversityBenchmark ./internal/exp -update` | `results/workload_diversity_summary.csv`, `results/workload_diversity_per_seed.csv` |

> **Chronology:** The initial tag, later feature/ranking changes, and accounting-corrected reevaluation are distinguished in §15.2. The current Stage 2 settings are not a new blind holdout.

---

## 17. References

1. M. Zheng, J. Tucek, D. Huang, F. Qin, M. Lillibridge, E. S. Yang, B. W. Zhao, and S. Singh. "Torturing Databases for Fun and Profit." *11th USENIX Symposium on Operating Systems Design and Implementation (OSDI '14)*, pp. 449–464, 2014. https://www.usenix.org/conference/osdi14/technical-sessions/presentation/zheng_mai
2. T. S. Pillai, V. Chidambaram, R. Alagappan, S. Al-Kiswany, A. C. Arpaci-Dusseau, and R. H. Arpaci-Dusseau. "All File Systems Are Not Created Equal: On the Complexity of Crafting Crash-Consistent Applications." *11th USENIX Symposium on Operating Systems Design and Implementation (OSDI '14)*, pp. 433–448, 2014. https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai
3. J. Bornholt, A. Kaufmann, J. Li, A. Krishnamurthy, E. Torlak, and X. Wang. "Specifying and Checking File System Crash-Consistency Models." *Proceedings of the 21st ACM International Conference on Architectural Support for Programming Languages and Operating Systems (ASPLOS '16)*, pp. 83–98, 2016. https://doi.org/10.1145/2980024.2872406
4. J. Mohan, A. Martinez, S. Ponnapalli, P. Raju, and V. Chidambaram. "Finding Crash-Consistency Bugs with Bounded Black-Box Crash Testing." *13th USENIX Symposium on Operating Systems Design and Implementation (OSDI '18)*, pp. 33–50, 2018. https://www.usenix.org/conference/osdi18/presentation/mohan
5. S. Kim, M. Xu, S. Kashyap, J. Yoon, W. Xu, and T. Kim. "Finding Semantic Bugs in File Systems with an Extensible Fuzzing Framework." *27th ACM Symposium on Operating Systems Principles (SOSP '19)*, pp. 147–161, 2019. https://doi.org/10.1145/3341301.3359662
6. X. Fu, W.-H. Kim, A. P. Shreepathi, M. Ismail, S. Wadkar, D. Lee, and C. Min. "Witcher: Systematic Crash Consistency Testing for Non-Volatile Memory Key-Value Stores." *28th ACM Symposium on Operating Systems Principles (SOSP '21)*, pp. 100–115, 2021. https://doi.org/10.1145/3477132.3483556
7. S. Kalbfleisch, L. Werling, and F. Bellosa. "Vinter: Automatic Non-Volatile Memory Crash Consistency Testing for Full Systems." *2022 USENIX Annual Technical Conference (USENIX ATC '22)*, pp. 933–950, 2022. https://www.usenix.org/conference/atc22/presentation/werling
8. H. LeBlanc, S. Pailoor, O. S. K. R. E., I. Dillig, J. Bornholt, and V. Chidambaram. "Chipmunk: Investigating Crash-Consistency in Persistent-Memory File Systems." *18th European Conference on Computer Systems (EuroSys '23)*, pp. 718–733, 2023. https://doi.org/10.1145/3552326.3567498
9. B. Jiao, A. Goel, and A.-I. A. Wang. "Silhouette: Leveraging Consistency Mechanisms to Detect Bugs in Persistent Memory-Based File Systems." *23rd USENIX Conference on File and Storage Technologies (FAST '25)*, 2025. https://www.usenix.org/conference/fast25/presentation/jiao
10. Y. Gu, I. Neal, J. Xu, S. C. Lee, A. Said, M. Haydar, J. Van Geffen, R. Kadekodi, A. Quinn, and B. Kasikci. "Scalable and Accurate Application-Level Crash-Consistency Testing via Representative Testing." *Proceedings of the ACM on Programming Languages*, vol. 9, OOPSLA1, Article 97, 2025. https://doi.org/10.1145/3720431
11. Y. Zhang, J. Qiu, H. Xu, and J. Xue. "C3: Finding Counting-Related Crash Consistency Atomicity Bugs for Persistent Memory." *ACM Transactions on Storage*, vol. 22, no. 3, 2026. https://doi.org/10.1145/3786994
12. CockroachDB Pebble. "crl-release-25.4, crl-release-26.1: TestWALFailoverRandomized failure," issue #5825, 2026. https://github.com/cockroachdb/pebble/issues/5825
13. CockroachDB Pebble. "checkpoint: ensure manifest durable before marker creation," commit `15b500fbdeb2878bdb6bbea2704332bccc32110c`, 2026. https://github.com/cockroachdb/pebble/commit/15b500fbdeb2878bdb6bbea2704332bccc32110c
14. A. Kryczka. "Verifying crash-recovery with lost buffered writes." RocksDB Blog, October 5, 2022. https://rocksdb.org/blog/2022/10/05/lost-buffered-write-recovery.html
15. CockroachDB Pebble. "v2.1.7," release `66d468e449bbd52ddf9e53c3a7cdec37e885aaee`, August 24, 2026. https://github.com/cockroachdb/pebble/releases/tag/v2.1.7
