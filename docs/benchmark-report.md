# CraConTest: Multi-Seed Evaluation Across Fault Models

**Date:** 2026-11-29  
**Git Commit:** `0c79236b1982`

**Evaluation Engine:** CockroachDB Pebble v2.1.7 (Go runtime: go1.27.4)  
**Workload Seeds (32):** `[42 100 200 300 400 500 600 700 800 900 1001 1002 1003 1004 1005 1006 1007 1008 1009 1010 1011 1012 1013 1014 1015 1016 1017 1018 1019 1020 1021 1022]`  
**Retention Policies:** `0%/100%`  
**Execution Time:** 213.58 seconds total

**Null Control (MUT-0):** 0 observed failures across 32 evaluated seeds at 0%/100% retention  

---

## 1. Executive Summary

This report documents the empirical evaluation of crash-consistency ranking strategies across 32 deterministic workload seeds on CockroachDB's Pebble key-value store, covering 9 fault model(s) (`MUT-1, MUT-2, MUT-3, MUT-4, MUT-5, MUT-6, MUT-7, MUT-8, MUT-9`) at 0%/100% retention.

### 1.1 Key Findings

**DCG achieves lower cost-to-first-failure than R2 on sparse faults.**

Observed comparison:
- **MUT-5 (Sparse $k$-th WAL Sync Drop, $k=1$):** DCG median $k_1 = 1.0$ (mean $1.00$, 95% CI $[1.00, 1.00]$), R2 median $k_1 = 11.0$ (mean $13.04$, 95% CI $[12.64, 13.47]$; R2/DCG median ratio 11.0), and B0 median $k_1 = 25.0$ (mean $33.75$; B0/DCG median ratio 25.0); ratios are candidate-count ratios, not wall-clock speedups.
- **Null-control observation (MUT-0):** 0 failures across 32 evaluated seeds at 0%/100% retention.
- **MUT-8 (Compaction-Triggered SST Sync Drop):** DCG reaches the first failure at median $k_1 = 1.0$ (Mean 1.00) vs R2 median $k_1 = 3.0$ (Mean 3.42) and B0 median $k_1 = 5.0$ (Mean 6.49), discovers $S_{25} = 12.88$ mean distinct failing states at $B=25$ (vs R2 6.73 and B0 2.12), and $S_{100}$ Mean 12.88 (vs R2 12.80 and B0 5.19).

---

## 2. Experimental Methodology

### 2.1 Evaluated Storage Engine & Calibrated Workloads

- **Engine:** CockroachDB Pebble `v2.1.7` running in-memory with virtual filesystem recording (`internal/vfsrec`).
- **Workload Configuration:** 120 client operations per seed (50% Set, 20% Get, 10% Delete, 10% Two-Key Atomic Batch, 5% Range Delete, 5% Iteration; 16 keys, 64B values, `SyncEvery = 8`, `FlushEvery = 40`).
- **Evaluated Seed Set:** 32 deterministic workload seeds across 9 fault summary group(s), totaling 95848 evaluated candidate states.

### 2.2 Fault Model Taxonomy

| Fault Model | Class | Target File / Trigger | Recovery Symptom | Failure Density |
|---|---|---|---|---|
| **MUT-0** | Control | Unfaulted filesystem | 0 observed failures across 32 runs | 0.0% (observed: 0) |
| **MUT-1** | Dense | All WAL `Sync()` calls suppressed | Prefix / durability violation (`v1:<sha256>`) | 36.4% |
| **MUT-2** | Dense/Sparse | MANIFEST `Sync()` calls suppressed | Open error (`v1:open_error:manifest_corrupt`) | 47.3% |
| **MUT-3** | Dense/Sparse | Parent directory syncs suppressed | Prefix / durability violation (`v1:<sha256>`) | 42.5% |
| **MUT-4** | Dense/Sparse | Memtable SST flush syncs suppressed | Open error (`v1:open_error:table_corrupt`) | 29.8% |
| **MUT-5** | Sparse | Strictly $k$-th WAL sync dropped ($k=1$) | Prefix / durability violation (`v1:<sha256>`) | 2.7% |
| **MUT-6** | Sparse | Second `MANIFEST` sync dropped (first post-open manifest sync) | Prefix / durability violation (`v1:<sha256>`) | 0.8% |
| **MUT-7** | Fires, 0 Observed Failures | Directory sync drop after `CURRENT`/`OPTIONS` rename | None (Pebble v2 creates `CURRENT` once on Open) | 0.0% |
| **MUT-8** | Windowed | Compaction/flush SST sync drop after `CompactionBegin` (RocksDB #10460) | Open error (`v1:open_error:table_corrupt`) | 15.2% |
| **MUT-9** | Dense/Sparse | Single $k$-th directory sync drop ($k=1$) | Prefix / durability violation (`v1:<sha256>`) | 41.4% ($k=1$) |

### 2.3 Evaluated Ranking Strategies

1. **DCG (Durability-Contract Guided):** Trace-derived durability-contract analysis that prioritizes concrete durability contract violations (dangling table references, uncommitted directory renames, dropped WAL sync records) before exploring uncontracted state representatives.
2. **DCG-PR (Partial-Retention Prior):** Variant of DCG that promotes partial-retention cutoffs with coexisting unsynced directory entries (coinciding with `DCG` under endpoint 0%/100% benchmark policies).
3. **DCG-FlagOnly (Ordering Ablation):** Uses the same scored representative selection as DCG, then shuffles representatives within flagged and unflagged tiers. This comparison does not isolate the binary flags alone.
4. **Risk-Horizon Guided (RHG / B7):** Scores cutoffs by reachable uncommitted mutations and hazard surfaces.
5. **R2 (State-Representative Random):** Partitions 0% retention candidates into equivalence classes by canonical `StateKey`, selects boundary-adjacent representatives within each `StateKey` class before shuffling classes, and tests redundant cutoffs afterward.
6. **R1 (0%-Retention-First Random):** Partitions universe into 0% unsynced data retention and 100% retention; evaluates 0% retention first in random order.
7. **B1/B2/B3/B4/B5/B6 (Deterministic Baselines):** FIFO (`b1`), LIFO (`b2`), Stride (`b3`), Combined (`b4`), Representative (`b5`), and Sync-Boundary (`b6`).
8. **B0 (Uniform Random):** Pure random selection across candidate cutoffs.

---

## 3. Empirical Results & Statistical Summary

$S_{25}$ and $S_{100}$ count distinct failing `(StateKey, retention)` classes within the first 25 and 100 picks, respectively, or the whole universe if smaller. They do not count distinct disk images.

### 3.1 MUT-1 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 311 Candidates, Density: 36.4%)

- **Average Failures per Run:** 113.4 (Violations: 113.4, Open Errors: 0.0, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 2.73

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 28.0 | 28.00 | 8.0 | 0.7888 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 28.0 | 28.00 | 8.0 | 0.7888 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 28.0 | 28.00 | 16.0 | 0.7523 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 18.0 | 18.00 | 28.0 | 28.00 | 7.5 | 0.7264 |
| **R2 (Representative)** | 1.0 [1.0, 1.0] | 1.40 [1.37, 1.44] | 1.0 | 2.0 | 17.0 | 17.50 | 28.0 | 28.00 | 23.0 | 0.7475 |
| R1 (0%-Retention) | 1.0 [1.0, 1.0] | 1.38 [1.34, 1.42] | 1.0 | 2.0 | 12.0 | 12.13 | 24.0 | 23.63 | 79.0 | 0.7500 |
| B6 (Sync-Boundary) | 17.0 [17.0, 17.0] | 17.00 [17.00, 17.00] | 17.0 | 17.0 | 5.0 | 5.00 | 13.0 | 13.00 | 31.0 | 0.4284 |
| representative | 25.0 [25.0, 25.0] | 25.00 [25.00, 25.00] | 25.0 | 25.0 | 1.0 | 1.00 | 25.0 | 25.00 | 59.0 | 0.4319 |
| combined | 51.0 [51.0, 51.0] | 51.00 [51.00, 51.00] | 51.0 | 51.0 | 0.0 | 0.00 | 6.0 | 6.06 | 217.0 | 0.4415 |
| fifo | 61.0 [61.0, 61.0] | 61.00 [61.00, 61.00] | 61.0 | 61.0 | 0.0 | 0.00 | 3.0 | 3.12 | 226.0 | 0.4098 |
| LIFO (Recent-First) | 5.0 [5.0, 5.0] | 5.00 [5.00, 5.00] | 5.0 | 5.0 | 7.0 | 7.00 | 13.0 | 12.66 | 95.0 | 0.5935 |
| stride | 5.0 [5.0, 5.0] | 5.00 [5.00, 5.00] | 5.0 | 5.0 | 12.0 | 11.84 | 18.0 | 17.72 | 179.5 | 0.5078 |
| B0 (Uniform Random) | 2.0 [2.0, 2.0] | 2.73 [2.61, 2.84] | 1.0 | 6.0 | 7.0 | 7.38 | 18.0 | 17.66 | 156.0 | 0.5001 |

### 3.2 MUT-2 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 333 Candidates, Density: 47.3%)

- **Average Failures per Run:** 157.6 (Violations: 0.0, Open Errors: 157.6, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 2.11

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 33.0 | 33.00 | 1.0 | 0.7493 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 33.0 | 33.00 | 1.0 | 0.7493 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 33.0 | 33.00 | 1.0 | 0.7457 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 24.0 | 24.00 | 33.0 | 33.00 | 1.0 | 0.7445 |
| **R2 (Representative)** | 1.0 [1.0, 1.0] | 1.17 [1.15, 1.20] | 1.0 | 2.0 | 21.0 | 21.12 | 33.0 | 33.00 | 1.0 | 0.7438 |
| R1 (0%-Retention) | 1.0 [1.0, 1.0] | 1.05 [1.04, 1.06] | 1.0 | 1.0 | 9.0 | 8.68 | 23.0 | 22.88 | 1.0 | 0.7500 |
| B6 (Sync-Boundary) | 5.0 [5.0, 5.0] | 5.00 [5.00, 5.00] | 5.0 | 5.0 | 11.0 | 11.00 | 30.0 | 30.00 | 5.0 | 0.4822 |
| representative | 13.0 [13.0, 13.0] | 13.00 [13.00, 13.00] | 13.0 | 13.0 | 7.0 | 7.00 | 33.0 | 33.00 | 13.0 | 0.4782 |
| combined | 13.0 [13.0, 13.0] | 13.00 [13.00, 13.00] | 13.0 | 13.0 | 5.0 | 5.00 | 11.0 | 11.03 | 13.0 | 0.4906 |
| fifo | 19.0 [19.0, 19.0] | 19.00 [19.00, 19.00] | 19.0 | 19.0 | 3.0 | 3.00 | 9.0 | 9.03 | 19.0 | 0.4745 |
| LIFO (Recent-First) | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 7.0 | 7.00 | 11.0 | 11.34 | 1.0 | 0.5285 |
| stride | 3.0 [3.0, 3.0] | 2.84 [2.71, 2.98] | 2.0 | 3.0 | 8.0 | 7.78 | 16.0 | 15.84 | 3.0 | 0.5004 |
| B0 (Uniform Random) | 2.0 [2.0, 2.0] | 2.10 [2.03, 2.17] | 1.0 | 4.0 | 6.0 | 5.88 | 14.0 | 13.91 | 2.0 | 0.5001 |

### 3.3 MUT-3 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 307 Candidates, Density: 42.5%)

- **Average Failures per Run:** 130.6 (Violations: 130.6, Open Errors: 0.0, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 2.34

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 27.0 | 27.00 | 21.0 | 0.7591 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 27.0 | 27.00 | 21.0 | 0.7591 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 27.0 | 27.00 | 4.0 | 0.7436 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 21.0 | 21.03 | 27.0 | 27.00 | 11.0 | 0.7351 |
| **R2 (Representative)** | 1.0 [1.0, 1.0] | 1.42 [1.39, 1.46] | 1.0 | 2.0 | 17.0 | 17.24 | 27.0 | 27.00 | 6.0 | 0.7383 |
| R1 (0%-Retention) | 1.0 [1.0, 1.0] | 1.17 [1.15, 1.19] | 1.0 | 2.0 | 7.0 | 7.19 | 19.0 | 18.94 | 4.0 | 0.7500 |
| B6 (Sync-Boundary) | 9.0 [9.0, 9.0] | 9.00 [9.00, 9.00] | 9.0 | 9.0 | 9.0 | 9.00 | 21.0 | 21.00 | 15.0 | 0.4457 |
| representative | 25.0 [25.0, 25.0] | 25.00 [25.00, 25.00] | 25.0 | 25.0 | 1.0 | 1.00 | 27.0 | 26.84 | 33.0 | 0.4410 |
| combined | 37.0 [37.0, 37.0] | 37.00 [37.00, 37.00] | 37.0 | 37.0 | 0.0 | 0.00 | 5.0 | 5.91 | 39.0 | 0.4408 |
| fifo | 47.0 [47.0, 47.0] | 47.00 [47.00, 47.00] | 47.0 | 47.0 | 0.0 | 0.00 | 3.0 | 3.91 | 109.0 | 0.4267 |
| LIFO (Recent-First) | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 7.0 | 7.16 | 12.0 | 12.06 | 202.0 | 0.5766 |
| stride | 4.0 [4.0, 4.0] | 4.19 [4.04, 4.33] | 4.0 | 5.0 | 6.0 | 5.91 | 11.5 | 11.44 | 7.0 | 0.5109 |
| B0 (Uniform Random) | 2.0 [2.0, 2.0] | 2.32 [2.24, 2.41] | 1.0 | 5.0 | 5.0 | 5.00 | 11.0 | 11.29 | 8.0 | 0.5004 |

### 3.4 MUT-4 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 335 Candidates, Density: 29.8%)

- **Average Failures per Run:** 99.9 (Violations: 0.0, Open Errors: 99.9, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 3.34

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 22.0 | 21.69 | 22.0 | 21.69 | 1.0 | 0.8058 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 22.0 | 21.69 | 22.0 | 21.69 | 1.0 | 0.8058 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 22.0 | 21.69 | 22.0 | 21.69 | 1.0 | 0.7493 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 17.0 | 16.69 | 22.0 | 21.69 | 1.0 | 0.7093 |
| **R2 (Representative)** | 1.0 [1.0, 2.0] | 1.93 [1.87, 2.00] | 1.0 | 4.0 | 13.0 | 12.60 | 22.0 | 21.69 | 1.0 | 0.7405 |
| R1 (0%-Retention) | 1.0 [1.0, 1.0] | 1.68 [1.63, 1.73] | 1.0 | 3.0 | 5.0 | 5.39 | 15.0 | 14.60 | 1.0 | 0.7502 |
| B6 (Sync-Boundary) | 31.0 [31.0, 32.0] | 31.62 [31.24, 32.01] | 31.0 | 33.0 | 0.0 | 0.00 | 17.0 | 16.69 | 31.0 | 0.3518 |
| representative | 41.0 [41.0, 42.0] | 41.62 [41.24, 42.01] | 41.0 | 43.0 | 0.0 | 0.00 | 21.0 | 20.69 | 41.0 | 0.3581 |
| combined | 123.0 [120.0, 126.0] | 122.44 [119.30, 125.57] | 111.2 | 132.8 | 0.0 | 0.00 | 0.0 | 0.03 | 123.0 | 0.3314 |
| fifo | 137.0 [134.0, 140.0] | 136.44 [133.30, 139.57] | 125.2 | 146.8 | 0.0 | 0.00 | 0.0 | 0.00 | 137.0 | 0.2996 |
| LIFO (Recent-First) | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 8.0 | 8.00 | 12.0 | 12.25 | 1.0 | 0.7034 |
| stride | 9.0 [9.0, 9.0] | 8.91 [8.80, 9.01] | 9.0 | 9.0 | 3.0 | 3.00 | 6.0 | 6.34 | 9.0 | 0.4889 |
| B0 (Uniform Random) | 3.0 [2.0, 3.0] | 3.42 [3.27, 3.57] | 1.0 | 7.0 | 4.0 | 3.66 | 9.0 | 8.67 | 3.0 | 0.5002 |

### 3.5 MUT-5 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 339 Candidates, Density: 2.7%)

- **Average Failures per Run:** 9.0 (Violations: 9.0, Open Errors: 0.0, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 34.02

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 2.0 | 2.00 | 2.0 | 2.00 | 1.0 | 0.9041 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 2.0 | 2.00 | 2.0 | 2.00 | 1.0 | 0.9041 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 2.0 | 2.00 | 2.0 | 2.00 | 1.0 | 0.7611 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 2.0 | 1.81 | 2.0 | 2.00 | 1.0 | 0.7937 |
| **R2 (Representative)** | 11.0 [11.0, 12.0] | 13.04 [12.64, 13.47] | 2.0 | 27.0 | 1.0 | 1.31 | 2.0 | 2.00 | 11.0 | 0.7498 |
| R1 (0%-Retention) | 13.0 [12.0, 13.0] | 16.88 [16.21, 17.55] | 2.0 | 37.0 | 1.0 | 0.89 | 2.0 | 1.58 | 13.0 | 0.7517 |
| B6 (Sync-Boundary) | 17.0 [17.0, 17.0] | 17.00 [17.00, 17.00] | 17.0 | 17.0 | 1.0 | 1.00 | 1.0 | 1.00 | 17.0 | 0.6812 |
| representative | 25.0 [25.0, 25.0] | 25.00 [25.00, 25.00] | 25.0 | 25.0 | 1.0 | 1.00 | 1.0 | 1.00 | 25.0 | 0.6786 |
| combined | 59.0 [59.0, 59.0] | 59.19 [58.97, 59.40] | 59.0 | 59.0 | 0.0 | 0.00 | 2.0 | 2.00 | 59.0 | 0.8032 |
| fifo | 61.0 [61.0, 61.0] | 61.00 [61.00, 61.00] | 61.0 | 61.0 | 0.0 | 0.00 | 2.0 | 2.00 | 61.0 | 0.7979 |
| LIFO (Recent-First) | 264.0 [259.0, 267.0] | 262.25 [258.20, 266.30] | 243.6 | 275.0 | 0.0 | 0.00 | 0.0 | 0.00 | 264.0 | 0.2051 |
| stride | 5.0 [5.0, 5.0] | 5.00 [5.00, 5.00] | 5.0 | 5.0 | 1.0 | 1.00 | 2.0 | 2.00 | 5.0 | 0.5199 |
| B0 (Uniform Random) | 25.0 [23.0, 27.0] | 33.75 [32.30, 35.22] | 4.0 | 74.0 | 1.0 | 0.53 | 1.0 | 1.22 | 25.0 | 0.4961 |

### 3.6 MUT-6 Evaluation (32 Seeds, 13 Active w/ Failures: Avg 339 Candidates, Density: 0.8%)

- **Average Failures per Run:** 2.8 (Violations: 2.8, Open Errors: 0.0, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 42.01

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 4.0 | 4.00 | 4.0 | 4.00 | 3.0 | 0.9450 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 4.0 | 4.00 | 4.0 | 4.00 | 3.0 | 0.9450 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.19 [1.16, 1.21] | 1.0 | 2.0 | 4.0 | 4.00 | 4.0 | 4.00 | 3.0 | 0.8635 |
| **RHG (Risk-Horizon)** | 14.0 [14.0, 15.0] | 14.08 [13.50, 14.65] | 13.0 | 15.0 | 3.0 | 3.00 | 4.0 | 4.00 | 19.0 | 0.8520 |
| **R2 (Representative)** | 6.0 [6.0, 7.0] | 7.59 [7.19, 7.99] | 1.0 | 16.0 | 3.0 | 2.68 | 4.0 | 4.00 | 17.0 | 0.8367 |
| R1 (0%-Retention) | 16.0 [14.0, 18.0] | 20.72 [19.28, 22.26] | 3.0 | 45.0 | 1.0 | 0.95 | 3.0 | 2.97 | 51.0 | 0.7502 |
| B6 (Sync-Boundary) | 43.0 [43.0, 43.0] | 43.15 [42.38, 43.93] | 41.4 | 45.0 | 0.0 | 0.00 | 3.0 | 3.00 | 47.0 | 0.5166 |
| representative | 51.0 [51.0, 51.0] | 51.15 [50.38, 51.93] | 49.4 | 53.0 | 0.0 | 0.00 | 3.0 | 3.00 | 55.0 | 0.5064 |
| combined | 145.0 [137.0, 147.0] | 141.92 [134.40, 149.45] | 125.0 | 154.6 | 0.0 | 0.00 | 0.0 | 0.00 | 147.0 | 0.2908 |
| fifo | 225.0 [221.0, 225.0] | 222.08 [215.16, 229.00] | 205.0 | 232.6 | 0.0 | 0.00 | 0.0 | 0.00 | 227.0 | 0.3210 |
| LIFO (Recent-First) | 103.0 [97.0, 103.0] | 101.00 [97.37, 104.63] | 95.0 | 108.2 | 0.0 | 0.00 | 0.0 | 1.00 | 107.0 | 0.6820 |
| stride | 13.0 [13.0, 33.0] | 28.38 [11.84, 44.93] | 13.0 | 77.4 | 1.0 | 0.69 | 2.0 | 2.00 | 118.0 | 0.5252 |
| B0 (Uniform Random) | 30.0 [27.0, 33.0] | 41.24 [38.41, 44.10] | 6.0 | 94.0 | 0.0 | 0.52 | 2.0 | 1.77 | 96.0 | 0.5017 |

### 3.7 MUT-7 Evaluation (32 Seeds, 0 Active w/ Failures: Avg 335 Candidates, Density: 0.0%)

- **Average Failures per Run:** 0.0 (Violations: 0.0, Open Errors: 0.0, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 0.00

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| **DCG-PR (Partial Prior)** | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| **DCG-FlagOnly** | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| **RHG (Risk-Horizon)** | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| **R2 (Representative)** | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| R1 (0%-Retention) | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| B6 (Sync-Boundary) | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| representative | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| combined | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| fifo | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| LIFO (Recent-First) | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| stride | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |
| B0 (Uniform Random) | 0.0 [0.0, 0.0] | 0.00 [0.00, 0.00] | 0.0 | 0.0 | 0.0 | 0.00 | 0.0 | 0.00 | 0.0 | 0.0000 |

### 3.8 MUT-8 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 357 Candidates, Density: 15.2%)

- **Average Failures per Run:** 54.2 (Violations: 0.0, Open Errors: 54.2, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 6.52

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 13.0 | 12.88 | 13.0 | 12.88 | 1.0 | 0.8578 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 13.0 | 12.88 | 13.0 | 12.88 | 1.0 | 0.8578 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 13.0 | 12.88 | 13.0 | 12.88 | 1.0 | 0.7585 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 8.0 | 7.88 | 13.0 | 12.88 | 1.0 | 0.6896 |
| **R2 (Representative)** | 3.0 [2.0, 3.0] | 3.42 [3.30, 3.54] | 1.0 | 7.0 | 7.0 | 6.73 | 13.0 | 12.80 | 3.0 | 0.7434 |
| R1 (0%-Retention) | 2.0 [2.0, 3.0] | 3.32 [3.17, 3.48] | 1.0 | 7.0 | 3.0 | 3.30 | 8.0 | 8.45 | 2.0 | 0.7501 |
| B6 (Sync-Boundary) | 55.0 [55.0, 55.0] | 55.25 [54.85, 55.65] | 55.0 | 57.0 | 0.0 | 0.00 | 10.0 | 9.88 | 55.0 | 0.2526 |
| representative | 65.0 [65.0, 65.0] | 65.25 [64.85, 65.65] | 65.0 | 67.0 | 0.0 | 0.00 | 12.0 | 11.88 | 65.0 | 0.2667 |
| combined | 181.0 [175.0, 183.0] | 178.69 [174.51, 182.86] | 169.0 | 191.0 | 0.0 | 0.00 | 0.0 | 0.00 | 181.0 | 0.1951 |
| fifo | 251.0 [247.0, 253.0] | 249.94 [246.41, 253.47] | 241.0 | 261.0 | 0.0 | 0.00 | 0.0 | 0.00 | 251.0 | 0.1530 |
| LIFO (Recent-First) | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 8.0 | 8.00 | 12.0 | 11.75 | 1.0 | 0.8498 |
| stride | 15.0 [14.5, 15.0] | 14.62 [14.43, 14.82] | 14.0 | 15.0 | 2.0 | 2.03 | 4.0 | 3.91 | 15.0 | 0.4884 |
| B0 (Uniform Random) | 5.0 [4.0, 5.0] | 6.49 [6.19, 6.80] | 1.0 | 14.0 | 2.0 | 2.12 | 5.0 | 5.19 | 5.0 | 0.4992 |

### 3.9 MUT-9 Evaluation (32 Seeds, 32 Active w/ Failures: Avg 337 Candidates, Density: 41.4%)

- **Average Failures per Run:** 139.6 (Violations: 139.6, Open Errors: 0.0, Panics: 0.0, Hangs: 0.0)
- **Theoretical Expectation $E[K_1] = (N+1)/(m+1)$ (active seeds):** 2.41

| Strategy | $k_1$ Median [95% CI] | $k_1$ Mean [95% CI] | $k_1$ $P_{10}$ | $k_1$ $P_{90}$ | $S_{25}$ Median | $S_{25}$ Mean | $S_{100}$ Median | $S_{100}$ Mean | $B_{\text{full}}$ Median | $\text{AUC}_{\text{norm}}$ |
|---|---|---|---|---|---|---|---|---|---|---|
| **DCG (Guided)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 27.0 | 27.00 | 20.0 | 0.7667 |
| **DCG-PR (Partial Prior)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 27.0 | 27.00 | 20.0 | 0.7667 |
| **DCG-FlagOnly** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 25.0 | 25.00 | 27.0 | 27.00 | 16.0 | 0.7452 |
| **RHG (Risk-Horizon)** | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 20.0 | 20.00 | 27.0 | 27.00 | 36.0 | 0.7317 |
| **R2 (Representative)** | 1.0 [1.0, 1.0] | 1.38 [1.34, 1.41] | 1.0 | 2.0 | 18.0 | 17.75 | 27.0 | 27.00 | 21.0 | 0.7420 |
| R1 (0%-Retention) | 1.0 [1.0, 1.0] | 1.20 [1.18, 1.23] | 1.0 | 2.0 | 6.0 | 5.61 | 17.0 | 17.49 | 36.5 | 0.7500 |
| B6 (Sync-Boundary) | 17.0 [17.0, 17.0] | 17.00 [17.00, 17.00] | 17.0 | 17.0 | 5.0 | 5.00 | 26.0 | 26.00 | 111.0 | 0.4387 |
| representative | 25.0 [25.0, 25.0] | 25.00 [25.00, 25.00] | 25.0 | 25.0 | 1.0 | 1.00 | 26.0 | 26.00 | 111.0 | 0.4342 |
| combined | 49.0 [49.0, 49.0] | 49.00 [49.00, 49.00] | 49.0 | 49.0 | 0.0 | 0.00 | 5.0 | 5.06 | 228.0 | 0.4281 |
| fifo | 59.0 [59.0, 59.0] | 59.00 [59.00, 59.00] | 59.0 | 59.0 | 0.0 | 0.00 | 3.0 | 3.06 | 133.0 | 0.4154 |
| LIFO (Recent-First) | 1.0 [1.0, 1.0] | 1.00 [1.00, 1.00] | 1.0 | 1.0 | 7.0 | 7.00 | 11.0 | 10.94 | 11.0 | 0.5876 |
| stride | 5.0 [5.0, 5.0] | 5.00 [5.00, 5.00] | 5.0 | 5.0 | 3.0 | 2.72 | 9.0 | 8.81 | 85.5 | 0.4998 |
| B0 (Uniform Random) | 2.0 [2.0, 2.0] | 2.42 [2.33, 2.51] | 1.0 | 5.0 | 3.0 | 3.31 | 10.0 | 9.79 | 75.0 | 0.5002 |

---

## 4. Comparative Analysis

### 4.1 Cost-to-First-Failure ($k_1$) on MUT-5

On **MUT-5** ($k=1$ WAL sync drop across 32 active seeds):

1. **R2 (Representative Random):** Observed median $k_1 = 11.0$ (mean $13.04$, $P_{10} = 2.0$, $P_{90} = 27.0$).
2. **DCG (Durability-Contract Guided):** Observed median $k_1 = 1.0$ (mean $1.00$, $P_{10} = 1.0$, $P_{90} = 1.0$).

### 4.2 Early-Budget State Coverage ($S_{25}$ vs $S_{100}$) and Ablation

On **MUT-9** ($k=1$), DCG observed mean $S_{25} = 25.00$ (R2: 17.75, B0: 3.31) and mean $S_{100} = 27.00$ (R2: 27.00, B0: 9.79). On **MUT-8**, DCG observed mean $S_{25} = 12.88$ (R2: 6.73, B0: 2.12) and mean $S_{100} = 12.88$ (R2: 12.80, B0: 5.19).

- **DCG-FlagOnly Ablation:** Mean $k_1 = 1.00$ / $S_{25} = 25.00$ on MUT-9 and mean $k_1 = 1.00$ / $S_{25} = 12.88$ on MUT-8.
- **MUT-6 ordering comparison:** Full DCG achieved mean $k_1 = 1.00$ compared to 1.19 for `DCG-FlagOnly`.

### 4.3 MUT-8 Evaluation (Compaction-Triggered SST Sync Drop)

Under MUT-8 (15.2% failure density across 32 seeds), DCG observed median $k_1 = 1.0$ (mean 1.00) vs R2 median $k_1 = 3.0$ (mean 3.42) and B0 median $k_1 = 5.0$ (mean 6.49), with $S_{25}$ mean 12.88 (R2: 6.73, B0: 2.12) and $S_{100}$ mean 12.88 (R2: 12.80, B0: 5.19).

