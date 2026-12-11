# CraConTest — Crash Model Specification

This document defines precisely what constitutes a "crash" in CraConTest, what
post-crash states are valid, what constitutes a violation, and what Pebble's
durability contract guarantees about synced versus unsynced data surviving a
crash. It is intended to be concrete enough for implementing the consistency
oracle.

## Scope

CraConTest models crashes at the **virtual filesystem (VFS) layer**, not at the
device or kernel level. A crash is a sudden halt after which only data that has
been explicitly synced is guaranteed to survive. The framework does not model
sector-level write tearing, device firmware reordering, or power-fail
capacitors. This is a controlled experiment that trades physical realism for
reproducibility and determinism.

## What is a Crash

A crash occurs at a specific point in a persistence event trace: after event *k*,
the system halts. All filesystem state up to and including event *k* is visible
to the crash model. Subsequent events never happened.

### Post-Crash Filesystem State

Given a crash at event *k*, the post-crash filesystem contains:

1. **Synced data**: all data that was written and then followed by a successful
   `Sync()` or `SyncData()` call on the same file, or a `Sync()` on the
   directory for directory entries. This data **must** be present.

2. **Unsynced data**: data written to a file but not yet synced. This data
   **may or may not** survive. The survival of each unsynced 4096-byte data
   block or directory entry is determined independently, with probability
   controlled by `CrashCloneCfg.UnsyncedDataPercent`.

3. **Never-written data**: data from events after *k*. This data **must not**
   be present.

### Pebble's CrashClone Implementation

CraConTest uses Pebble's `vfs.NewCrashableMem()` and `MemFS.CrashClone()` to
construct post-crash filesystem states. The implementation
(source: [`vfs/mem_fs.go`](https://github.com/cockroachdb/pebble/blob/v2.1.7/vfs/mem_fs.go))
works as follows:

- Each `memNode` maintains both `data` (current) and `syncedData` (last synced)
  byte slices for files, and both `children` (current) and `syncedChildren`
  (last synced) maps for directories.

- `File.Sync()` and `File.SyncData()` copy current data to synced data.
  `File.SyncTo()` returns `(false, nil)` and does **not** update synced state
  (no durability guarantee).

- `CrashClone` acquires an exclusive lock (`cloneMu.Lock()`) to freeze all
  filesystem mutations, then recursively clones the tree:
  - **Directories**: start from `syncedChildren`, then randomly include
    unsynced entries with probability `UnsyncedDataPercent`.
  - **Files**: start from `syncedData`, then iterate over unsynced 4096-byte
    blocks and randomly include each with probability `UnsyncedDataPercent`.
    Gaps between included unsynced blocks are zero-filled.

#### Intermediate Retention Determinism via `deterministicPartialClone`

While raw upstream `MemFS.CrashClone` provides fast in-memory snapshots, Go's randomized map iteration order over `f.children` causes `CrashClone` to consume pseudo-random numbers in an unstable order whenever `1 <= UnsyncedDataPercent <= 99`. Consequently, invoking raw `MemFS.CrashClone` repeatedly with the exact same seed can produce multiple distinct filesystem images (logged diagnostically in `internal/trace/event_test.go:TestCrashCloneSeedReproducibility`).

To eliminate this nondeterminism and guarantee bit-for-bit reproducibility across all retention policies, CraConTest wraps replay snapshots in `replay.State.Clone(percent, seed)` (`internal/replay/replay.go:117-138`), which explicitly handles all three retention regimes:
- **`percent == 0`**: delegates directly to `MemFS.CrashClone` with `UnsyncedDataPercent: 0` (RNG-free).
- **`percent == 100`**: delegates directly to `MemFS.CrashClone` with `UnsyncedDataPercent: 100` and `rand.New(rand.NewPCG(0, seed))` (seed-invariant because every `IntN(100) < 100` check succeeds unconditionally).
- **`1 <= percent <= 99`**: constructs `base0` (`UnsyncedDataPercent: 0`) and passes the live `s.memFS` directly to `deterministicPartialCloneWithLinks` using `rng := rand.New(rand.NewPCG(0, seed))`, ensuring every intermediate state is bounded between `base0` and `100%` (`TestReplayEndpointEquivalenceAndBoundaryContainment`), preserving hard-link aliasing via `s.linkGroups()` and sampling shorter in-place rewrites (`len(currBytes) < len(syncedBytes)`) atomically as a whole truncation decision. Note that while `0%` and `100%` bound every intermediate policy `p%`, two distinct intermediate percentages `p1 < p2` are not guaranteed to be bitwise subsets at every offset because retaining an unsynced directory at `p2` that was skipped at `p1` consumes additional RNG draws for its children.

In this model, `State.Clone` captures exact `fileSyncedBytes` snapshots at each file's latest `Sync`/`SyncData` (or `SyncTo` with `FullSync=true`). For intermediate retention policies (`1..99%`), for files whose directory entry is synced (`syncedSet[name] == true`), `deterministicPartialClone` reads `syncedBytes` from `base0` (`CrashClone(0)`), and consults `fileSyncedBytes` for unsynced directory entries. `deterministicPartialClone` partitions each file into 4KB blocks. Any 4KB block where the live file contents differ from the synced snapshot (`syncedBytes`) is sampled sequentially from the candidate's PCG PRNG stream (`rand.New(rand.NewPCG(0, seed))`) as directory entries are traversed in sorted lexicographical order (`sort.Strings`) and differing 4KB blocks are traversed in ascending offset order, deciding whether that block retains the unsynced live dirty bytes or reverts to the durable snapshot (`syncedBytes`). Unsynced directory entries are similarly sampled independently in sorted lexicographical order, as verified in `TestDeterministicPartialCloneStatisticalFidelity` and `TestReplayPartialCloneInPlaceOverwriteAfterSync`. This ensures 100% seed determinism for any retention policy from 0% to 100% (`TestReplayClonePartialRetentionSeedDeterminism`) while preserving high statistical retention fidelity across seeds.

## Pebble's Durability Contract

Pebble provides the following persistence guarantees:

### Synced Operations

An operation whose data has been written to the WAL and whose WAL file has been
synced (`SyncData()` on the WAL file) is **durably committed**. After any crash,
the operation must be recoverable. Pebble's WAL writer uses
`vfs.NewSyncingFile` to wrap the WAL file, and the syncing file's `Sync()`
delegates to `File.SyncData()`.

### Unsynced Operations

An operation written to the WAL but not yet synced **may or may not** survive
a crash. However, under CraConTest's global prefix oracle model, the surviving operations must form a **prefix** of the write
order (the no-hole rule, defined below). Note that this global prefix rule over unsynced `NoSync` writes is CraConTest's oracle model, not a cross-channel guarantee promised by Pebble's documented durability contract.

### Flushed Data

When a memtable is flushed to an SSTable:

1. The SSTable is written via `vfs.NewSyncingFile`, syncing via `SyncData()`.
2. A new manifest version edit is written and synced (`Sync()` on the manifest).
3. The data directory is synced (`Sync()` on the directory handle from `OpenDir`).

Each sync step must complete for the flush to be durable. A crash between any of
these steps may leave the data partially persisted.

## The Prefix (No-Hole) Rule

This is the central invariant of the consistency oracle.

### Statement

After a crash, the recovered database state must equal the state produced by
applying some **prefix** of the commit order. That prefix must include at least
all durably committed (synced) operations.

Formally: let operations be ordered by their commit sequence number. The oracle computes the lower bound $L$ as the state after the last client operation that completed with `Sync: true` (or the initial state if no synchronous operation has completed). The recovered database state $S$ must equal some whole-operation prefix between $L$ and the state after the latest begun mutation at the cutoff.

### What This Means

- **Rule 1 (`durably_committed`)**: If the recovered database state is strictly older than lower bound $L$ ($S < L$), an acknowledged synchronous write has been lost, violating Rule 1.
- **Rule 2 (`atomic_batch`)**: Multi-key client transactions must commit atomically. A batch operation is either fully present or fully absent in the recovered database; observing an interior state containing only a subset of the batch's keys violates Rule 2.
- **Rule 3 (`prefix`)**: An unsynced commit-order hole exists where a later write is present while an earlier one is absent ($S \notin [L, U]$).
- **No resurrection**: if an operation never began before the crash cutoff (`BeginEvent > cut`), or was overwritten/deleted before a later durable state, it must not appear in the recovered state (in-flight operations with `BeginEvent <= cut` are permitted in `states[lower:]` as valid prefix states).

### Why the Independent Rule is Wrong

An alternative model treats each unsynced write independently: each may or may
not survive with no ordering constraint. This model is **incorrect** because it
accepts illegal recoveries. Consider:

```
Op 1: PUT(A, 1)   — written to WAL, not synced
Op 2: PUT(B, 2)   — written to WAL, not synced
Op 3: PUT(C, 3)   — written to WAL, synced
```

Under the independent model, a recovery with Op 1 missing but Op 2 present
would be accepted. Under the prefix rule, this is a violation: Op 2 is present
but an earlier operation (Op 1) is missing, creating a hole.

The prefix rule matches how Pebble's WAL replay actually works and how
RocksDB's crash tests validate recovery (see the RocksDB
["lost buffered writes" blog post](https://rocksdb.org/blog/2022/10/05/lost-buffered-write-recovery.html):
valid recovery means all recovered writes are older than all lost writes).

## WAL Replay and Recovery Semantics in Pebble

Pebble's recovery process, implemented in `open.go` (function `replayWAL`),
replays WAL files to reconstruct in-memory state:

### Earlier WALs vs. the Last WAL

- **Earlier WALs** (`strictWALTail = true`): these were closed cleanly. Any
  unexpected end-of-file or invalid chunk in a closed WAL is treated as data
  corruption, aborting `Open()`.

- **The last (active) WAL** (`strictWALTail = false`): may end abruptly due to
  an incomplete in-flight write at the time of crash. When
  `record.ErrUnexpectedEOF` is encountered in the last WAL, Pebble tolerates
  the incomplete tail and stops replaying — this is a normal torn-tail
  condition.

### Torn and Invalid Records

Invalid or zeroed chunks (from WAL preallocation or recycling) trigger a
read-ahead check in `record.Reader`. The WAL format includes sync-offset
headers in sync chunks: if a subsequent chunk has a `syncedOffset` greater than
the offset of the invalid data, this demonstrates a **hole** in the durable log —
data was synced past the point of corruption, confirming real corruption rather
than a torn tail. This directly enforces the no-hole invariant at the WAL level.

### Sequence Number Monotonicity

During replay, batches with a sequence number less than or equal to the
previously replayed sequence number are skipped. This maintains monotonic prefix
ordering and deduplicates records across failover WAL segments.

## Oracle Classification Rules

The oracle classifies each crash-recovery outcome into exactly one class:

| Class | Definition |
|-------|-----------|
| **valid** | Recovered state matches some prefix of the commit order that includes all synced operations. |
| **violation** | A specific rule is violated: a synced write is missing, a hole exists, a batch is partial, or a never-written key appears. |
| `open_error` | `pebble.Open()` returns an error (or returns a `nil` `*pebble.DB` without error). Recorded separately from `violation` outcomes. |
| `panic` | Recovery triggers a panic or fatal log (Pebble's default logger calls `os.Exit(1)`). |
| `hang` | Recovery does not complete within the configured timeout. |
| `oracle_error` | The oracle itself cannot determine the outcome (internal error). |

### Violation Sub-Types

| Violation | Description |
|-----------|-------------|
| Lost acknowledged synced write | A key whose write was acknowledged and synced is absent after recovery. |
| Hole in commit order | A later unsynced write is present but an earlier one is absent. |
| Partial batch | Some but not all keys from an atomic batch are present. |
| Unexpected resurrection | A key that was never written, or was deleted and synced, appears after recovery. |
| Structural inconsistency (`Rule: "structural"`) | Post-open `DB.CheckLevels()` fails (`recovery.CheckIntegrity`), or forward and backward iteration disagree / `DumpContents()` fails. Recorded as `violation` by `exp.RunExplore`. |

## Prefix Reference Model

`oracle.Check` does not track per-operation `pending` or `volatile` residency classes; instead, it constructs the sequence of legal prefix states `states[lower:]` for all operations whose `BeginEvent <= cut` (plus atomic batch interiors for Rule 2), anchored at `lower` (the last acknowledged synchronous mutation at or before `cut`), and checks whether the recovered database state equals any prefix state in `states[lower:]`.

## DiskWriteCategory Labels

Pebble labels file operations with a `DiskWriteCategory` string (type defined in
`vfs/disk_health.go`). The following categories are used internally by Pebble
v2.1.7:

| Category | Used For |
|----------|----------|
| `"pebble-wal"` | Write-ahead log files |
| `"pebble-manifest"` | MANIFEST (version set) files |
| `"pebble-memtable-flush"` | SSTable files produced by memtable flush |
| `"pebble-compaction"` | SSTable files produced by compaction |
| `"pebble-blob-file-rewrite"` | Blob file rewrites |
| `"unspecified"` | Default when no category applies |

These categories, together with the file type, allow the trace to label each
persistence event without modifying Pebble.

## Sync Dispatch in Pebble v2.1.7

Understanding how Pebble dispatches sync calls is critical for the VFS wrapper:

- **WAL files** and **SSTable files**: writes are wrapped in
  `vfs.NewSyncingFile`, which dispatches `Sync()` through `File.SyncData()`.
  The wrapper must intercept both `Sync()` and `SyncData()`.

- **Manifest files**: synced via `File.Sync()` directly.

- **Directory handles** (`OpenDir`): synced via `File.Sync()` to persist
  directory entries (new file names after flush or compaction).

The VFS recording layer and the fault injection layer must intercept both
`Sync()` and `SyncData()` on all files to correctly capture and manipulate
persistence boundaries.

## Seeded Fault Models and Structural Durability Invariants

To thoroughly evaluate crash-consistency ranking strategies across diverse failure densities and lifecycle triggers, CraConTest defines 10 fault models (`MUT-0` through `MUT-9`):

| Fault Model | Target Barrier | Scope | Expected Recovery Symptom |
|---|---|---|---|
| `MUT-0` | None (null control) | Null pass-through | No failures observed in the evaluated endpoint controls |
| `MUT-1` | WAL `SyncData` / `Sync` | Dense (all WAL syncs dropped) | Durability violation: lost acknowledged writes (`v1:<sha256>`) |
| `MUT-2` | Manifest `Sync` | Dense (all manifest syncs dropped) | Open error: corrupted or unparseable manifest (`v1:open_error:manifest_corrupt`) |
| `MUT-3` | Directory `Sync` (`OpenDir`) | Dense (all directory syncs dropped) | Durability violation: lost acknowledged files / unlinked SSTs (`v1:<sha256>`) |
| `MUT-4` | Memtable flush SST `SyncData` | Dense (all flush SST syncs dropped) | Open error: table size mismatch or corrupted SST (`v1:open_error:table_corrupt`) |
| `MUT-5` | WAL `SyncData` | Sparse (single $k$-th WAL sync dropped, $k=1$) | Durability violation: lost acknowledged writes from targeted sync (`v1:<sha256>`) |
| `MUT-6` | Second manifest `Sync` (first post-open manifest sync) | Sparse (~0.8% density) | Durability violation: manifest sync drop causes lost committed state (`v1:<sha256>`) |
| `MUT-7` | Directory `Sync` after `CURRENT`/`OPTIONS` rename | No-op control on Pebble v2.1.7 (0.0% density; Pebble v2 creates `CURRENT` once during `Open` and recovers cleanly if `OPTIONS` is lost) | None (clean recovery on Pebble v2.1.7) |
| `MUT-8` | Compaction/flush SST `SyncData` after `CompactionBegin` | Windowed (~15.2% density; RocksDB #10460 compaction sync drop) | Open error: missing or corrupted compacted SST (`v1:open_error:table_corrupt`) |
| `MUT-9` | Directory `Sync` (`OpenDir`) | Dense ($k=1$, ~41.4% density) / Sparse ($k \in \{7,9,10,12\}$, 0.8%–12.4% density; flush/compaction directory syncs). Directory-entry tracking was added after inspecting MUT-9, so MUT-9 evaluates parameterized $k$-generalization within the directory-sync family. | Durability violation: lost unpersisted directory entry (`v1:<sha256>`) |

> **Dense vs. Sparse Taxonomy Note:** In the benchmark taxonomy above, `MUT-1` through `MUT-4` are grouped as dense class-wide barrier drops (29.8%–47.3% failure density). Note that `faults.IsSparse` (`internal/faults/faults.go`) returns `false` for `MUT-0..2` and `true` for non-WAL or selective barriers (`MUT-3..9`, `MUT-X1..X6`) relative to WAL write frequency.

### Structural Tracking of POSIX Durability Contracts

Storage engine crash-consistency contracts require coordinated persistence across three distinct filesystem boundaries. In `internal/graph/features.go`, CraConTest causally tracks each primary durability-contract flag in a single forward pass over recorded `trace.Event` records without inspecting recovery outcomes (while secondary tie-breakers `BarrierProximity`/`NextBarrier` and `ReverseRiskHorizon`/`Desc` in `internal/graph/graph.go:325,352` use offline whole-trace lookahead over the recorded trace, still strictly isolated from oracle outcomes and fault metadata):

1. **WAL Write Persistence Before Client Acknowledgment (`AckSyncMissing`):**
   Because `OpBegin`/`OpEnd` markers do not carry a `Sync` bit, `ackOps` records every error-free acknowledged mutating client operation (`trace.MutatingOperation(event.OpKind) && event.Err == ""`, including `NoSync` writes). At each cutoff, the tracker recomputes `UnpersistedAckOps` across `ackOps` and sets `AckSyncMissing = true` whenever any acknowledged operation's recorded WAL write span still overlaps uncovered `dirtySpans` **or** the WAL file's parent directory entry remains unsynced (`!fi.dirEntrySynced || unsyncedDirs[fi.parentDir]`), clearing once a subsequent WAL + directory sync covers those bytes and entries. This flag identifies a potential durability violation at 0% retention; the recovery oracle still determines whether logical no-ops, overwrites, or later persistence make the recovered state legal.

2. **SSTable Data and Directory Entry Durability Prior to Manifest Commitment (`committedInManifest` / `DanglingTableCount`):**
   When Pebble flushes a memtable or executes a compaction, newly written SSTable files must be durably persisted before the version edit referencing them is committed in the `MANIFEST`. Durability of an SSTable requires both conditions: (a) all dirty byte spans of the table file are synced via `SyncData()` (`dirtyBytes == 0`), and (b) the directory entry referencing the table filename in its parent directory is synced via `File.Sync()` on the directory handle (`dirEntrySynced == true`). `DanglingTableCount` is implemented as a **trace-level lifecycle heuristic** (`internal/graph/features.go:814,899`): it stages qualifying dirty/unsynced SSTables on any `MANIFEST` write and promotes them on `MANIFEST` sync without decoding binary `VersionEdit` table references (so a metadata-only manifest edit can trigger the heuristic when an unrelated dirty SSTable exists—a feature heuristic false-positive, not an oracle false-positive). Or if a `MANIFEST` file itself remains dirty/uncommitted (`manifestDirtyUncommitted`), `DanglingTableCount` is also incremented. A crash cutoff at this point can leave the manifest pointing to a missing or truncated table, causing recovery open errors (`manifest_corrupt` or `table_corrupt`).

3. **Parent Directory Durability Across Namespace Lineage (`UnsyncedDirectoryRename`):**
   Under POSIX semantics, filesystem metadata operations—including `Create`, `OpenReadWrite(Created=true)`, `ReuseForWrite`, `Rename`, `Link`, and `MkdirAll`—modify the containing directory (`unsyncedDirs` / `dirEntrySynced`). Directory sync events (`trace.KindSync` with `Dir: true`) clear pending records strictly for matching directory paths. Separately, `UnsyncedDirectoryRename` inspects `pendingRenames` from `KindRename` operations that remain unsynced across lifecycle boundaries: `isCrit` flags critical metadata/manifest paths (`MANIFEST*`, `CURRENT.*`, `marker.manifest.*`, and `OPTIONS*`), while `pendingCount` counts all violating renames—gating only `OPTIONS*` and `.log` renames on `hasAckSyncOp` (set only when a mutating client op observes an actual WAL `Sync`/`SyncData` event via `currentOpHadSync` before `KindOpEnd`).
