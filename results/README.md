# CraConTest Experimental Results Artifacts

This directory stores the reference experimental data, empirical evaluations, and statistical discovery tables produced by the CraConTest framework on CockroachDB Pebble (`v2.1.7`).

The artifacts in `results/` are organized into two distinct stages:

---

## Stage 1: Single-Run Reference Directories & Discovery Curves

Stage 1 retains single-seed (`Seed=42`) traces, histories, candidate universes, journals and historical outcome tables. All seven sets of candidate identities, classes and signatures reproduce with the oracle at `b636fef`; `c231463` introduced the MUT-1 category signatures. Later ranking and discovery exports evaluated those outcomes offline, not with a new oracle. The [runbook](../docs/reproduce.md#2-main-experiment-1000-operation-workload) distinguishes replaying the historical oracle from regenerating the 13 rankings. `TestGateG4` and `TestMainRunArtifactsMatchStoredTables` check cached discovery curves, not a fresh exploration.

1. **Smoke Run Directories (`results/smoke_mut0`, `results/smoke_mut1`):**
   - Workload: 100 operations, Seed 42, 16 keys, 64-byte values (`experiments/configs/smoke.json`).
   - Faults: `MUT-0` (unfaulted null control) and `MUT-1` (dense WAL sync drop).
   - Artifacts: `run.json`, `trace.json`, `history.json`, `universe.json`, `journal.ndjson`, `outcomes.json`, `ranking_*.json`, `curves.csv`, `positions.csv`.
   - Discovery curve tables and plots: `discovery_mut0.csv`, `discovery_mut1.csv`, `plot_mut0.svg`, `plot_mut1.svg`.

2. **Main Dense-Fault Directories (`results/main_mut0` through `results/main_mut4`):**
   - Workload: 1,000 operations, Seed 42, 64 keys, 128-byte values (`experiments/configs/main.json`).
   - Faults: `MUT-0` (null control), `MUT-1` (dense WAL sync drop), `MUT-2` (dense manifest sync drop), `MUT-3` (dense directory sync drop), `MUT-4` (dense SST flush sync drop).
   - Failure densities: 28.0% to 49.6% across `MUT-1..4` (0 violations on `MUT-0`).
   - Artifacts: Full trace, candidate universe (~2,000 candidates), complete explore journal, outcomes, canonical ranking permutations (`ranking_b0.json`, `ranking_b4.json`, `ranking_b5.json`, `ranking_b6.json`), `curves.csv`, `positions.csv`.
   - Discovery curve tables and plots: `discovery_main_mut0..4.csv`, `plot_main_mut0..4.svg`.

> **Note on Naming & Invariants:** Directory names `results/main_mut0..4` and `results/smoke_mut0..1` are canonical and must not be altered, ensuring `TestGateG4` and `TestMainRunArtifactsMatchStoredTables` continuously pass.

---

## Stage 2: Multi-Seed Benchmark & Holdout CSV Tables

Stage 2 publishes summary and per-seed tables. The in-sample benchmark uses 32 workload seeds and 120 operations per seed; other suites have the designs listed below. The per-seed CSVs reproduce the paired analyses in `analysis/paired_stats.py`. They do not contain every shuffle draw or trace; rebuilding the pooled shuffle quantiles and their two-stage intervals requires running the frozen generator.

Under `v1.1.3-evaluation-freeze` (`0c79236b1982`, updating `v1.1.2-evaluation-freeze`), the main benchmark records per-seed means over 100 shuffles for `R1`, `R2`, `DCG-FlagOnly`, and `B0`; B0 also records medians and percentiles. Only uniform B0 permutations have the theoretical expectation $E[K_1]=(N+1)/(m+1)$ for $m>0$. Finite shuffle means estimate their respective ranking distributions; the uniform expectation does not apply to guided or partitioned strategies. Descriptive means and paired single-ranking tests are separate estimands in `analysis/paired_stats.py`.

1. **In-Sample Multi-Seed Benchmark (`results/benchmark_summary.csv`, `results/benchmark_per_seed.csv`):**
   - Scope: nine exported fault models (`MUT-1` through `MUT-9`, 288 seed/fault runs), plus a separate 32-seed `MUT-0` control. The control is not included in these two CSVs.
   - `benchmark_summary.csv`: Summary statistics for the 13 strategies. Randomized strategies use a two-stage seed/shuffle bootstrap; deterministic strategies use Student's $t$ intervals for means and bootstrap intervals for medians. $S_{25}$ and $S_{100}$ count failing `(StateKey, retention)` classes at fixed candidate budgets, not distinct disk images or exhaustive coverage.
   - `benchmark_per_seed.csv`: 3,744 rows of per-seed, per-strategy discovery metrics for the 288 exported runs, including `fault_id`, `seed`, `universe_size`, `total_failures`, `strategy_code`, `k1_single`, `s25_single`, and shuffle-mean discovery columns.

2. **Holdout & Out-of-Contract Benchmark (`results/holdout_summary.csv`, `results/holdout_per_seed.csv`):**
   - Scope: 17 holdout and out-of-contract fault settings across 32 seeds (544 runs total).
     - Parameterized WAL sync drops: `MUT-X1_k2`, `MUT-X1_k3`, `MUT-X1_k4`, `MUT-X1_k6`, `MUT-X1_k9`.
     - Parameterized MANIFEST sync drops: `MUT-X2_k1`, `MUT-X2_k3`, `MUT-X2_k4`, `MUT-X2_k5`.
     - Parameterized SST sync drops: `MUT-X3_k1`, `MUT-X3_k2`, `MUT-X3_k3`.
     - Stochastic sync drops: `MUT-X4_p04` (flaky 4% non-dir sync drop), `MUT-X5_p12` (flaky 12% dir sync drop).
     - Out-of-contract controls: `MUT-X6_k2`, `MUT-X6_k5`, `MUT-X6_k9` (silent WAL write drops; all `Sync()` calls succeed).
   - `holdout_summary.csv`: Aggregated summary statistics across 32 seeds for each strategy and fault model.
   - `holdout_per_seed.csv`: Unaggregated 32-seed per-seed discovery metrics enabling paired non-parametric statistical hypothesis testing (one-sided exact sign test and Wilcoxon signed-rank test with Holm-Bonferroni FWER adjustment) via `analysis/paired_stats.py`.

3. **Pebble #5825 Case Study Benchmark (`results/casestudy_pebble5825_summary.csv`, `results/casestudy_pebble5825_per_seed.csv`):**
   - Scope: Real-world bug from CockroachDB Pebble issue #5825 evaluated across 32 deterministic seeds under partial retention policies (0%, 50%, 100%) with manifest rotation (`-max-manifest-size 1`).
     - `MUT-0` (unfaulted baseline): Parent directory sync is not forced upon file creation or rename. In partial-retention states (50%), file data survives while the unsynced parent directory entry is dropped, reproducing Pebble #5825 (58 total failures across 25 of 32 failing seeds).
   - `BARRIER-5825` (Manifest-Rotation Barrier Control): Enforces a parent-directory sync before creating a new `marker.manifest.*` file. In the evaluated model, this makes the pending `MANIFEST-xxxxxx` entry durable before its marker; no failures are observed across the 32 evaluated seeds.
   - `casestudy_pebble5825_summary.csv`: Aggregated summary statistics across 32 seeds comparing standard DCG, DCG-PR (`dcg-pr`), DCG Flag-Only, R2, R1, and baseline search heuristics.
   - `casestudy_pebble5825_per_seed.csv`: Unaggregated per-seed discovery metrics across 32 seeds. Standard DCG prioritizes 0% retention first (median/mean $k_1=203.00/243.84$); post-hoc `dcg-pr` discovers the failure at 2.00/12.40, compared with accounting-corrected B0 156.50/192.72 and representative B5 62.00/57.68.

4. **Checkpoint-enabled workload (`results/casestudy_checkpoint_summary.csv`, `results/casestudy_checkpoint_per_seed.csv`):**
   - Scope: 32 seeds, 0%, 50%, and 100% retention, `-checkpoint-at 60`. All metrics count failures anywhere in the workload, not just in the destination directory.
   - `MUT-0`: 53 failures on 31 seeds. Thirteen seeds have a FIFO failure before the first checkpoint; on seeds 600, 1007 and 1022 it is the only failure. The CSV does not identify the exact number attributable to checkpoints.
   - `BARRIER-CKPT`: the parent-directory barrier covers both primary and checkpoint markers; no failures were observed in 32 runs. This comparison does not isolate subsystem transfer.
   - `casestudy_checkpoint_summary.csv`: Accounting-corrected DCG-PR median/mean $k_1=246.00/156.90$ (AUC Failures 0.6346, AUC Bugs 0.7337), versus DCG 289.00/259.65, R2 261.00/271.70, and B0 204.00/233.98. The paired DCG-PR/R2 result is 23/8/0 on single-draw `k1_single` (`19/12/0` on `k1_failure_mean`).
   - `casestudy_checkpoint_per_seed.csv`: Unaggregated per-seed discovery metrics across all 32 seeds.

5. **MUT-5 Universe-Scaling Benchmark (`results/scaling_mut5_summary.csv`, `results/scaling_mut5_per_seed.csv`):**
   - Scope: Scaling behavior of prioritization strategies on `MUT-5` (single WAL sync drop) across operations $\in \{120, 300, 600, 1200\}$ and 8 seeds ($\in \{42, 100, 200, 300, 400, 500, 600, 700\}$), generating candidate universes from ~338 to ~2,958 candidates.
   - `scaling_mut5_summary.csv`: Summary metrics across the 4 operation counts showing mean and median $k_1$ for DCG, R2, R1, B0, and B2 (LIFO), along with average planning and exploration times.
   - `scaling_mut5_per_seed.csv`: Unaggregated per-seed, per-ops run metrics (32 runs total) recording `ops, seed, universe_size, k1_dcg, k1_r2, k1_r1, k1_b0, k1_b2, plan_rank_ms, explore_total_ms`.
   - Key findings: DCG has $k_1 = 1.00$ at each of the four evaluated operation counts. Over the same measured range, B0's mean of per-seed shuffle medians increases from 26.62 to 220.62 and B2 (LIFO) from 260.50 to 2,881.00. These finite measurements do not establish asymptotic growth rates. Mean planning and ranking time reaches 12.2 ms (max 18.0 ms) at approximately 3,000 candidates.

6. **Multi-Shape Null-Control Verification (`results/null_control_multishape.csv`):**
   - Scope: Extended empirical false-alarm verification across 12 distinct workload shapes (varying operations $\in [80, 300]$, key counts $\in [8, 64]$, value sizes $\in [32, 256]$ bytes, sync intervals $\in [4, 12]$, flush intervals $\in [25, 60]$, and compactions) and 9 seeds ($42, 100..800$) on `MUT-0` at 0%/100% retention policies (108 runs total).
   - Findings: No violations, open errors, panics, or hangs are observed across the 108 evaluated runs (57,050 crash candidates). Because workloads are fixed and candidates from one trace are dependent, these counts do not estimate a population false-alarm probability.

7. **Pebble Subsystem Discovery Benchmark (`results/subsystem_discovery.csv`):**
   - Scope: Systematic empirical discovery across Pebble v2.1.7 subsystems performing multi-file and directory-marker mutations (Workload A: External SSTable Ingestion, Workload B: Live Format-Version Ratcheting, Workload C: Combined Lifecycle Stress) under unfaulted `MUT-0` across intermediate retention policies `[0, 50, 100]` and seeds `42, 100, 777` (5,424 candidate states evaluated).
   - `subsystem_discovery.csv`: 9 data rows recording workload, seed, operations, maintenance parameters (`ingest_every`, `ratchet_at`, `checkpoint_at`, `max_manifest_file_size`), policies, universe size, violations, durably committed violations, prefix violations, structural violations, open errors, panics, hangs, `oracle_errors` (oracle verification errors as an integrity check: `0` across all 9 rows, enforced by `internal/exp/subsystem_discovery_test.go`; column added in `597afe6` and populated in `cdd8691`), and git commit hash.
    - Findings & Empirical Crash-Consistency Evaluation:
      - **0 `durably_committed` rule diagnoses** across all 9 runs (5,424 evaluated states, excluding the 21 `open_error` states from key-value checks; `durably_committed` is an exclusive oracle diagnostic rule—`prefix` takes precedence when a later `NoSync` key survives alongside a lost synced key).
      - **0 engine recovery panics or hangs**.
      - **Workload A (External SSTable Ingestion):** 0 `durably_committed` rule diagnoses. 40 prefix violations across seeds 42 (15) and 777 (25) reveal a cross-channel commit-order hole on direct (non-flushable) ingest: when `db.Ingest` takes the non-overlapping shortcut (`asFlushable = false`), Pebble allocates sequence number $s_2 > s_1$ (`ingest.go:1703`) and syncs `MANIFEST` (`version_set.go:649`) without syncing the active `.log` WAL containing preceding `NoSync` writes at sequence number $s_1 < s_2$. Upon a 0%-retention crash, $s_2$ survives via `MANIFEST` while $s_1$ is lost from the unsynced `WAL`, creating a cross-channel sequence hole (whereas overlapping flushable ingest syncs the shared WAL at `commit.go:289` and preserves strict prefix order).
      - **Workload B (Live Format Ratcheting):** 0 violations, 0 panics, and 3 open errors under 50% retention at initial database creation cutoffs (0 on seed 42, 2 on seed 100, 1 on seed 777). `atomicfs.LocateMarker` deterministically selects the latest valid format marker iteration under both full and partial retention.
    - **Workload C (Combined Stress):** 0 `durably_committed` rule diagnoses, 0 panics. 15 open errors occur exclusively under 50% partial retention: 3 during initial database creation of `MANIFEST-000001` before client op 1 (2 on seed 100, 1 on seed 777) and 12 during mid-workload manifest rotation and checkpointing (5 on seed 42, 5 on seed 100, 2 on seed 777) prior to directory sync.
    - Reproduction & Validation Commands:
      - Read-only validation + smoke mode: `go test -v -run TestSubsystemDiscovery ./internal/exp` (validates the committed 9-row `results/subsystem_discovery.csv` schema/invariants including `oracle_errors == 0`, and runs reduced-size 45–55 op smoke trials at seed `42`; on Workload B, enforces zero open errors and zero panics on all post-ratchet candidates `Event >= ratchetBegin` while permitting transient pre-op-1 initialization open errors under 50% partial retention).
      - Full CSV regeneration (80 ops, 3 seeds `42, 100, 777`): `go test -v -run TestSubsystemDiscovery ./internal/exp -update` (at `v1.1.3-evaluation-freeze` `0c79236b1982`, `-update` writes the byte-identical 9-row CSV and exits with status 1 due to the pre-`e767dfa` whole-run `OpenErrors != 0` assertion on Workload B seeds 100 and 777; on `main`, `-update` passes with exit code 0 and reproduces every non-stamp cell).

8. **Direct (non-flushable) `db.Ingest` 32-Seed Benchmark (`results/casestudy_ingest_summary.csv`, `results/casestudy_ingest_per_seed.csv`):**
   - Scope: Post-Freeze Evaluation 2 (Cross-Channel Ordering — Direct (non-flushable) `db.Ingest` cross-channel ordering divergence under a global prefix oracle, where sequence numbers advance and MANIFEST is synced without syncing preceding un-flushed WAL writes), evaluated across 32 seeds (`seed = 1..32`, 25 ops) under endpoint `[0, 100]` retention (>13,000 candidate crash states).
   - Findings: Under unfaulted `MUT-0` at endpoint (`0%/100%`) retention, **22 of 32 seeds** exhibit prefix violations (276 total failures; `casestudy_ingest_test.go` detects non-flushable ingestion without inspecting destination level, 66 of 276 violations across 7 seeds preceded any L0-specific direct placement, and 4 of the 10 zero-failure seeds `3, 5, 8, 26` still had direct placements—non-failure depends on whether an unsynced `NoSync` WAL write precedes a direct ingest before the next WAL sync). Under `BARRIER-INGEST`, no prefix violations are observed across the 32 evaluated seeds. DCG/DCG-PR median/mean $k_1$ is 1.00/2.18, R2 is 22.00/27.00, and accounting-corrected B0 is 23.50/34.32; the one-sided paired DCG/R2 comparison (`DCG` and `DCG-PR` are identical under 0%/100% retention) is `22/0/0` (one-sided sign $p=2.38\times 10^{-7}$, exact DP Wilcoxon $p=2.38\times 10^{-7}$ on both `k1_single` and `k1_failure_mean`).

9. **Multi-Distribution Workload Diversity Suite (`results/workload_diversity_summary.csv`, `results/workload_diversity_per_seed.csv`):**
   - Scope: Generalization evaluation across 5 standardized access distributions (`ycsb-a`, `ycsb-b`, `ycsb-f`, `overwrite-heavy`, `delete-heavy`) evaluated across 16 seeds (`seed = 1..16`, 25 ops) and 4 fault models (`MUT-0`, `MUT-1`, `MUT-5`, `MUT-9`).
   - Findings: No failures are observed on `MUT-0` across the 80 evaluated preset/seed trials. Across 14 failing settings (`ycsb-b/MUT-5` has 0 failures across all 16 seeds and is untestable), DCG has lower mean $k_1$ than corrected B0 on 14 and R2 on 13, with one **16/16 seed-level loss** on `delete-heavy/MUT-1` (`0/16/0` vs. `R2`, mean $k_1 = 3.00$ vs. `2.37`, reverse one-sided sign $p = 1.53\times 10^{-5}$). DCG $S_{25}$ is at least R2 on all 14 (9 strict, 5 ties). Corrected sparse examples are `ycsb-f/MUT-5` DCG/R2/B0 1.00/8.49/39.71 and `overwrite-heavy/MUT-5` 1.00/9.40/22.99.

---

## Statistical Reproduction Commands

To reproduce the paired statistical comparisons from the per-seed CSV tables:

```bash
# In-Sample Benchmark (MUT-1..9)
python3 analysis/paired_stats.py results/benchmark_per_seed.csv "Seeded Benchmark Faults (32 seeds)" MUT-1 MUT-2 MUT-3 MUT-4 MUT-5 MUT-6 MUT-8 MUT-9

# Holdout Suite (MUT-X1..X5)
python3 analysis/paired_stats.py results/holdout_per_seed.csv "Holdout Faults" MUT-X1_k2 MUT-X1_k3 MUT-X1_k4 MUT-X1_k6 MUT-X1_k9 MUT-X2_k1 MUT-X2_k3 MUT-X3_k1 MUT-X3_k2 MUT-X3_k3 MUT-X4_p04 MUT-X5_p12

# Out-of-Contract Control (MUT-X6)
python3 analysis/paired_stats.py results/holdout_per_seed.csv "Out-of-Contract Control" MUT-X6_k2 MUT-X6_k5 MUT-X6_k9

# Pebble #5825 Case Study Benchmark (MUT-0)
python3 analysis/paired_stats.py results/casestudy_pebble5825_per_seed.csv "Pebble #5825 Case Study (32 seeds)" MUT-0

# Pebble Checkpoint Case Study Benchmark (MUT-0)
python3 analysis/paired_stats.py results/casestudy_checkpoint_per_seed.csv "Pebble Checkpoint Case Study (32 seeds)" MUT-0

# Direct (non-flushable) db.Ingest 32-Seed Benchmark (MUT-0)
python3 analysis/paired_stats.py results/casestudy_ingest_per_seed.csv "Direct (non-flushable) Ingest (MUT-0)" MUT-0

# Multi-Distribution Workload Diversity Suite (5 presets x 4 faults)
python3 analysis/paired_stats.py results/workload_diversity_per_seed.csv "Workload Diversity (5 presets x 4 faults)"
```

---

## Provenance and Cross-Validation Contract

`results/` contains 37 CSV files in total (23 top-level summary, per-seed, discovery, and scaling CSVs plus 14 per-run `curves.csv` and `positions.csv` files across `main_mut0..4` and `smoke_mut0..1`). Each CSV's own schema/provenance is authoritative.

- **14 accounting-corrected CSVs carrying `git_commit = 0c79236b1982` (`v1.1.3-evaluation-freeze`):** all Stage 2 benchmark, holdout, case-study, workload-diversity, null-control, and subsystem-discovery CSVs. B0 `*_mean` fields are true shuffle means under the `0c79236b1982` regeneration (updating `v1.1.2-evaluation-freeze`, `f9202dfca579`).

- **Source vs. export:** `v1.1.2-evaluation-freeze` (`f9202df`) corrected B0 mean-vs-median aggregation in code, though its committed tree still carried CSVs stamped with earlier commits (`6eecbf865107` / `ff6ac305e3e2`), and `v1.1.2-evaluation-freeze` (`f9202df`) generated the earlier `28cfc62..90b1ffe` export. It is superseded by `v1.1.3-evaluation-freeze` (`0c79236b1982`), where the 14 stamped Stage 2 CSVs identify `0c79236b1982` and corrected B0 means match the closed-form uniform expectation $(N+1)/(m+1)$ within ~2% (e.g., `MUT-1` `2.41 -> 2.73`, `MUT-X1_k2` `25.53 -> 34.22`). Checking out tag `v1.1.3-evaluation-freeze` (`0c79236b1982`) gives the exact generating source tree (whose committed `results/` snapshot still holds the earlier `f9202dfca579` CSVs), whereas the `0c79236b1982`-stamped Stage 2 CSVs live on `main` from commit `cdd8691` onward. Reproducing the CSVs from scratch runs from a worktree at `v1.1.3-evaluation-freeze` and compares against the CSVs on `main`, while reproducing paired statistics runs directly on `main`. Post-freeze commits `93bc216` and `e6c8002` hardened `internal/replay/replay.go` so unsynced rename-over chooses the base or replacement inode atomically instead of block-blending; this branch is empirically unreachable on all published Stage 2 Pebble v2.1.7 configurations (Pebble v2.1.7 uses marker files rather than `CURRENT` rename-over and recorded renames target fresh filenames), so `HEAD` reproduces every stamped Stage 2 CSV cell identically. The in-sample summary, per-seed CSV and report were exported in a single clean run on Windows amd64, Go 1.27.4. Commit `f8169a70589e` subsequently refined report/generator wording (`internal/exp/benchmark.go`, `internal/exp/multiseed.go`) and unit tests without altering rankings or measurements, so `docs/benchmark-report.md` reflects the updated prose while its tables and CSVs match `0c79236b1982`. The other families retain their own exports; their CSVs do not record runtime or OS. Stage 1 uses the historical outcomes described above, not Stage 2 oracle signatures.

  The clean in-sample run reproduced the existing CSV bytes: SHA-256 `9c56f9153bb219105e52391c05f75ea8e1683fe4f80d122641593e135b4dfae1` for [the summary](benchmark_summary.csv) and `bebceace695d9c6ba9a2bfbedfc95f30464081995858135ba97468f4a7efe9e4` for [the per-seed table](benchmark_per_seed.csv). The [benchmark report](../docs/benchmark-report.md) records the revision and time of that run.

- **Active-seed aggregation, signature-based AUC, and statistical filters:**
  - **Active-seed convention:** Summary CSV means for $k_1$, $S_{25}$, $S_{100}$, and AUC average strictly over seeds with at least one failure (e.g., 13/32 active seeds on `MUT-6`, where active-seed `RHG` AUC is `0.8520` vs. `0.3461` over all 32 seeds), whereas per-seed CSVs include zero-failure rows.
  - **Signature-based `"AUC (Bugs)"` / `"distinct bugs"`:** These metrics count **distinct oracle signatures** (which depend on oracle signature grouping—e.g., 15 signatures at `b636fef` vs. 10 merged signatures at `HEAD` on `main_mut1`), not distinct upstream bug IDs.
  - **Statistical and markdown report filters:** `analysis/paired_stats.py` excludes settings with fewer than 8 failing seeds from the Holm family (in addition to zero-failure settings such as `MUT-X2_k4`/`k5`), and `internal/exp/benchmark.go`'s markdown `B0` P10/P90 column filters to failing runs.

- **Differences between `v1.1.2-evaluation-freeze` (`f9202dfca579`, exports `28cfc62..90b1ffe`, whose tree still carried CSVs stamped `6eecbf865107` / `ff6ac305e3e2`) and `v1.1.3-evaluation-freeze` (`0c79236b1982`):**
  - Corrected B0 `*_mean` values match the closed-form uniform expectation $(N+1)/(m+1)$ within ~2% (e.g., `MUT-1` `2.41 -> 2.73`, `MUT-X1_k2` `25.53 -> 34.22`).
  - Normalized AUC switched from a fixed budget grid to per-candidate trapezoidal integration.
  - The median $k_1$ column for randomized baselines (`multiseed.go:506`) computes the **pooled median across all `active_seeds x 100` shuffle draws** (e.g., checkpoint `B0` pooled median `204.00` over 3,100 draws, distinct from the median of the 31 per-seed medians `232.50` and distinct from `scaling_mut5_summary.csv`'s mean of per-seed shuffle medians, while mean $238.53 \to 233.98$).
  - Checkpoint-enabled universes increased by 3 candidates per seed.
  - In-sample single-draw W/L/T tallies shifted from `113/0/124` to `112/0/125` (`DCG` vs. `R2`) and from `2/0/235` to `0/0/237` (`DCG` vs. `DCG-FlagOnly`, with `13/0/224` on per-seed shuffle means).

- **9 top-level fixed-schema CSVs without a `git_commit` column** (in addition to the 14 per-run Stage 1 files):
  - **7 Stage 1 Single-Run Discovery Curve Tables:** `discovery_mut0.csv` and `discovery_mut1.csv` guarded byte-for-byte by `TestGateG4` (`internal/exp/gate_g4_test.go:20-95`); `discovery_main_mut0.csv` through `discovery_main_mut4.csv` guarded byte-for-byte by `TestMainRunArtifactsMatchStoredTables` (`internal/exp/main_artifacts_test.go:15-56`).
  - **2 Trace-Length Scaling Tables:** `scaling_mut5_per_seed.csv` validated read-only by `TestScalingMUT5` via `validateScalingCSV` (`internal/exp/scaling_test.go:17-75`), and both `scaling_mut5_per_seed.csv` and `scaling_mut5_summary.csv` regenerated together by `TestScalingMUT5 -update` (`internal/exp/scaling_test.go:77-115`).
