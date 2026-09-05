# Load Testing Findings

This document records the output of real load/concurrency testing run
against this checkout (`zzz_manual_load_test.go`,
`zzz_manual_bench_test.go` -- both gated behind
`CAIMANDB_MANUAL_BENCH=1`, not part of the normal `go test ./...`
suite), not projections or estimates. Every number below is from an
actual run, on a severely constrained single-vCPU / ~3.9GB-RAM
sandbox -- real production hardware will do better in absolute terms,
but the *relative* gap between operation types (the actual finding
here) is architectural, not a hardware artifact, and will reproduce on
any hardware under enough concurrent write load.

## Bulk import: 200,000 documents in 9.45s

```
IMPORT users FROM FILE '...users_200k.ndjson' FORMAT NDJSON BATCH 20000
Import complete: 200000 decoded, 200000 inserted, 0 errors, took 9.452000164s
heap alloc after GC: 871.1 MB (before GC: 1422.1 MB)
```

~21,200 docs/sec on a single core. Healthy, and consistent with the
project's own stated design intent for bulk import (LineDat/BULK MODE,
FLEX-COLUMN indexing deferred). Not a concern.

## FIXED (this pass): single-ID fast path for UPDATE/DELETE -- see "Fix applied" below

The full-scan half of the finding below is fixed: `updateLocal`/
`deleteLocal` (`ops_local.go`) now recognize a WHERE clause that
reduces to exactly `id = "<literal>"` and route it through a direct
`txn.Get(docKey(...))` -- the same O(1) lookup `FindByID` already used
-- instead of scanning every document in the block. The **lock
granularity** half is not: `UPDATE`/`DELETE` (of any shape, fast-path
or not) still take the same single whole-block lock they always did,
so concurrent writers still queue behind each other; see "Fix applied"
for measured before/after numbers and exactly what's still open.

## Original finding: UPDATE and DELETE serialize on a whole-block lock and full-scan on every call, regardless of the WHERE clause

50 concurrent workers, mixed workload (60% `FIND <block> <id>`, 20%
`INSERT`, 10% `UPDATE ... WHERE id = "..."`, 10% `DELETE ... WHERE id
= "..."`) against a block seeded with 5,000 documents, for 20 seconds:

```
find  :    2204 ops,     0 errs, p50=21.125µs    p95=63.174µs    p99=82.179µs
insert:     715 ops,     0 errs, p50=2.983836ms  p95=8.220107ms  p99=19.894601ms
update:     354 ops,     0 errs, p50=1.469966638s p95=1.558514522s p99=1.583742963s
delete:     370 ops,     0 errs, p50=1.466281704s p95=1.556320428s p99=1.58004377s
total: 3643 ops over 20s = 182 ops/sec
goroutines: 104 before load, 104 after (no leak)
```

`FIND <block> <id>` (a direct key lookup, `FindByID`'s O(1) path) is
fast: p99 82µs. `UPDATE`/`DELETE` with an equally simple `WHERE id =
"..."` -- logically the same "find one document by its ID" operation
-- are **~19,000x slower at p50** (1.47 seconds vs 21 microseconds),
even though every one of these test's `WHERE` clauses matched exactly
one document.

A second run with less contention (10 workers instead of 50, 90s
instead of 20s) confirms the latency scales with concurrency, as the
root cause below predicts -- lower, but still catastrophically slower
than `FIND`, and this was still only 10 concurrent writers:

```
find  :    7361 ops,     0 errs, p50=24.932µs     p95=73.082µs    p99=100.528µs
insert:    2522 ops,     0 errs, p50=3.10617ms    p95=7.580686ms  p99=10.75033ms
update:    1280 ops,     0 errs, p50=360.161542ms p95=433.24012ms p99=536.008046ms
delete:    1215 ops,     0 errs, p50=352.681682ms p95=424.757324ms p99=458.57936ms
total: 12378 ops over 1m30s = 138 ops/sec
goroutines: 104 before load, 104 after (no leak over a 90s sustained run)
```

Even at 10 concurrent writers, `UPDATE`/`DELETE` p50 is ~360ms --
roughly **14,000x** `FIND`'s p50. No goroutine growth across either
run (104 -> 104 both times), which is a real, if short (~2 minutes of
combined sustained load across both runs), soak signal against a leak
in the request path itself -- it says nothing about longer-horizon
concerns like Badger compaction behavior over hours/days, which
neither run was long enough to observe.

### Root cause (confirmed by reading the code, not just inferred from the numbers)

Both `updateLocal` and `deleteLocal` (`ops_local.go`):

1. Take a **single lock keyed by `db+block+shardID`**
   (`e.lockManager.Lock(lockKey)`) -- not per-document, not per-key
   range. Every concurrent `UPDATE`/`DELETE` against the same block
   queues behind this one lock, regardless of whether they'd touch
   different documents.
2. Once inside the lock, **scan every document key in the block**
   (`prefix := docKeyPrefix(block)`, then iterate) and evaluate
   `matchesWhere` per document -- there is no fast path that
   recognizes `WHERE id = "<literal>"` (or `WHERE _id = "<literal>"`)
   as a direct single-key lookup the way `FindByID`/`FIND <block>
   <id>` already has.

Under concurrent write load, these two combine: each `UPDATE`/`DELETE`
call holds the block-wide lock for the duration of a full scan, so
the Nth queued call waits for N-1 full scans to finish first, and the
scan cost itself grows as the block grows (concurrent `INSERT`s in
this same test kept adding documents throughout the run). This is a
classic head-of-line-blocking pattern, and it will get worse, not
better, on a larger block or under higher write concurrency -- this
test only ran ~350-370 `UPDATE`/`DELETE` calls in 20 seconds; a
production workload with steady write traffic on a hot block would
see this queue grow without bound.

### Why this matters for "is it production ready"

`FIND`'s read path is genuinely fast and doesn't show this problem.
But any workload that does `UPDATE`/`DELETE` by ID under real
concurrent write load -- which is an extremely common pattern (user
profile updates, status toggles, session deletes, etc.) -- will hit
this. A single hot block under moderate concurrent write traffic could
see request latency climb into the seconds, not milliseconds, purely
from this lock+scan pattern, independent of hardware.

### Fix applied: single-ID fast path (point 1 below), point 2 still open

Implemented: `singleIDEquality` (`query_filter.go`) recognizes a WHERE
clause -- flat `[]Filter` or the parsed `*parse.Expr` tree, whichever
the caller has -- that reduces to exactly one condition, `id =
"<literal>"`, with nothing else AND'd, OR'd, or NOT'd around it (both
parsers normalize `_id` to `id` before this ever runs, so `WHERE _id =
...` qualifies too). `updateLocal`/`deleteLocal` check this first and,
when it matches, do a single `txn.Get(docKey(block, id))` instead of
opening an iterator over the whole block -- the exact per-document
match/mutate/index/WAL/cache logic is unchanged and shared verbatim
between the fast path and the full scan (`updateOneItem` /
`deleteCandidateFromItem`), so a document reached either way is
updated/deleted identically; the fast path only changes *how a
candidate is found*, never what happens to it once found.

**What this does not change**: the whole-block lock
(`e.lockManager.Lock(dbName+block+shardID)`) is still taken up front,
by both paths, for the reason noted below -- it may be protecting
index consistency against other concurrent writers, not just guarding
the scan, and changing its scope needs its own design review before
anyone touches it. So concurrent `UPDATE`/`DELETE` calls against the
same block still fully serialize against each other; what's gone is
the O(block size) scan each one used to do *while* holding that lock.

**Measured impact** (same box, same `TestManualConcurrentCRUDLoad`,
before numbers from the "Original finding" section above):

| workers | duration | metric | before | after | change |
|---|---|---|---|---|---|
| 50 | 20s | update p50 | 1.470s | 87.2ms | ~16.9x faster |
| 50 | 20s | delete p50 | 1.466s | 85.2ms | ~17.2x faster |
| 50 | 20s | total ops/sec | 182 | 2,764 | ~15.2x |
| 10 | 90s | update p50 | 360ms | 15.2ms | ~23.7x faster |
| 10 | 90s | delete p50 | 353ms | 13.6ms | ~25.9x faster |
| 10 | 90s | total ops/sec | 138 | 2,749 | ~19.9x |

Both re-runs: 0 errors, goroutine count unchanged after the run (104
-> 104), same as the original baseline -- the fix didn't trade
correctness or leak-safety for speed.

`update`/`delete` p50 (~13-87ms) is still far above `find`'s (~20µs) --
expected, and exactly what the "what this does not change" paragraph
above predicts: with the scan gone, every concurrent `UPDATE`/`DELETE`
against the block is now queueing on lock acquisition alone, not on
scan time, but it's still queueing. Closing that remaining gap is
point 2 below, unattempted here on purpose.

### What's still open: finer-grained locking

The block-wide lock exists presumably to protect the scan-and-batch-
commit sequence from racing with other writers -- for the fast path
that's now really just "protect the single Get+Set+index-update from
racing," but that still needs a real design review before narrowing
(could be protecting secondary-index consistency against a concurrent
insert into the same block, not just data races on the same
document), not a rename fix. Reducing the lock's scope from "the
whole block" to something finer (per-key-range, or per-shard-slice
locking within a block) would let concurrent writes to *different*
documents proceed in parallel, which is the remaining throughput fix
beyond the single-ID fast path above. Whatever that fix ends up being,
it needs the same before/after `TestManualConcurrentCRUDLoad` treatment
this fix got -- not just a green functional test suite -- to prove it
actually moved the numbers.

## Side finding from re-measuring this: the per-client rate limit is now reachable

`DefaultConfig`'s `RateLimit` (10,000 requests/minute, keyed per
`authUser` -- `ratelimit.go`/`dsl_parser.go`) is a real per-client
production safety limit, not a measurement artifact -- but re-running
`TestManualConcurrentCRUDLoad` unmodified after the fix above hits it
almost immediately (all 50 workers share one bucket, `authUser
"admin"`), which surfaces as a wall of near-instant `"rate limited"`
errors that looks exactly like a correctness regression at first
glance (near-100% error rate, sub-microsecond p50s) but isn't one --
it's the limiter doing its job once the engine is fast enough to reach
it. Before this fix, `UPDATE`/`DELETE`'s own scan cost kept this
workload's real throughput (138-182 ops/sec measured above) far under
10,000/minute, so the limiter was structurally unreachable and this
was never visible. The benchmark (`zzz_manual_load_test.go`) now sets
`cfg.RateLimit` very high specifically so it keeps measuring
engine/lock/scan latency rather than an unrelated per-client throttle
-- a real deployment would size or disable that limit deliberately,
not have this benchmark silently paper over it.

## How to re-run these

```bash
export CAIMANDB_MANUAL_BENCH=1
# Import benchmark (needs an NDJSON file; generate one however you like):
export CAIMANDB_BENCH_FILE=/path/to/users.ndjson
go test ./internal/caimandb/ -run TestManualImportBenchmark1M -v -timeout 300s

# Mixed CRUD load test:
export CAIMANDB_LOAD_WORKERS=50      # optional, default 50
export CAIMANDB_LOAD_DURATION=20s    # optional, default 20s
go test ./internal/caimandb/ -run TestManualConcurrentCRUDLoad -v -timeout 120s
```

## FIXED (this pass): INSERT regressed to 217ms p50 once UPDATE/DELETE's fast path shipped -- and the fix itself exposed two real lock bugs

Once the single-ID fast path above shipped, `INSERT` got dramatically
*worse*: on the same 50-worker mixed workload, `insert` p50 went from
~3ms to **217.7ms** (p95 249.0ms, p99 277.7ms), while `update`/`delete`
improved as expected (p50 6.3ms/3.1ms). The cause: `insertWithIDLocal`/
`insertBatchLocalDetailed` (`ops_local.go`/`ops_insert.go`) still took
an exclusive `Lock(lockKey)` on the whole block, and the fast path
above made `update`/`delete` hold an `RLock` on that *same* key across
their entire Badger commit -- so every `INSERT` now queued behind
whatever `RLock` traffic happened to be in flight on that block,
instead of the reverse.

### Fix applied

`insertWithIDLocal` and `insertBatchLocalDetailed` now take
`RLock(lockKey)` + `Lock(docLockKey)` (per document id) instead of an
exclusive `Lock(lockKey)` -- the exact same pattern `updateLocal`/
`deleteLocal`'s fast path already uses, down to the same `docLockKey`
construction, so an `INSERT` and a concurrent `UPDATE`/`DELETE` on the
*same* id still correctly serialize through that shared per-id lock.
What changes is that an `INSERT` no longer excludes a concurrent
`UPDATE`/`DELETE` (or another `INSERT`) on a *different* id.

Result, same 50-worker workload, 20s, `RateLimit` raised (see below):

```
find  :   91500 ops, p50=16.3µs    p95=44.7µs    p99=73.1µs
insert:   30902 ops, p50=21.5ms    p95=32.5ms    p99=58.6ms
update:   15338 ops, p50=13.8ms    p95=24.2ms    p99=42.6ms
delete:   15145 ops, p50=3.0ms     p95=18.3ms    p99=31.4ms
total: 152885 ops over 20s = 7644 ops/sec, 0 errors
```

`insert` p50 217.7ms -> 21.5ms (~10x). `update` p50 rose slightly
(6.3ms -> 13.8ms) -- expected: it now genuinely competes with `INSERT`
for the block's `RLock` instead of having it to itself, and total
system throughput is far higher (7644 ops/sec vs. the low hundreds
before), so it's seeing more real contention overall, not a
regression in its own logic. It's still nowhere near the original
87ms full-scan cost. `insert` doesn't fully return to the original
~3ms because that number was measured single-document, uncontended;
this number is measured under the same heavy mixed load as
`update`/`delete`, competing for the same block.

### Two real lock bugs this fix surfaced (both fixed, both covered by regression tests)

Implementing the above wasn't a one-line change -- it broke two ways
before it worked, and both are worth recording because the second one
is a **pre-existing bug in `updateLocal`/`deleteLocal`'s fast path
too**, not something new:

1. **Self-deadlock on same-batch id collisions.** `insertBatchLocalDetailed`
   commits many documents (up to 2000, this engine's default turbo/
   LineDat batch size) in one call, so it has to lock multiple
   `docLockKey`s at once, in the same goroutine, before committing.
   `newShardedLockManager` maps every key to one of a fixed number of
   shards (100,000) via hashing -- and with 2000 keys into 100,000
   shards, at least one collision within a single batch has a >99.9999%
   probability (birthday paradox). Locking the same shard's
   `*sync.RWMutex` twice from the same goroutine without unlocking in
   between deadlocks that goroutine permanently (`sync.RWMutex` isn't
   reentrant). This surfaced as `TestEngine_LineDat_RealCrashRecovery`
   timing out waiting for a backlog to drain, not as a clean deadlock
   error. Fixed by deduplicating locks by **shard index**, not by id
   string, and acquiring them in sorted-shard-index order (so two
   concurrent batches sharing a shard can't deadlock against each
   other either). Regression test:
   `TestEngine_InsertBatch_ForcedShardCollision` (forces a real
   collision instead of relying on the >99.9999% probability).

2. **Self-deadlock when a document's shard coincides with its own
   block's shard -- pre-existing, not new.** `docLockKey` and `lockKey`
   were being hashed through the *same* shard array. If a specific
   document id's `docLockKey` happens to land on the identical shard as
   its own block's `lockKey` (a ~1-in-100,000 coincidence per id), the
   same goroutine's `RLock(lockKey)` and `Lock(docLockKey)` resolve to
   the *same* `*sync.RWMutex` -- an un-upgradeable, permanent
   self-deadlock. This is what `TestManualConcurrentCRUDLoad` actually
   hit once this fix's throughput increase meant enough distinct ids
   got exercised in one run for the coincidence to occur (confirmed:
   12 collisions found in 1,000,000 sampled candidate ids, matching
   the expected 1-in-100,000 rate). **This risk already existed in
   `updateLocal`/`deleteLocal`'s fast path before this session touched
   anything** -- it simply hadn't been hit yet by a workload with
   enough id cardinality to land on it. Fixed by giving per-document
   locks their own, separate shard array (`Engine.docLockManager`,
   distinct from `Engine.lockManager`), so a block key and a document
   key can never resolve to the same underlying mutex by construction,
   instead of merely being unlikely to. Regression test:
   `TestEngine_InsertWithID_ForcedBlockDocShardCollision` (forces a
   real block/doc shard collision for both `insertWithID` and
   `Update`, confirmed to hang forever without the fix and pass
   cleanly with it).

### Verification performed

Full package test suite (`go test ./internal/caimandb/...`, run in
batches on this sandbox to avoid OOM -- see "How to re-run these"),
both with and without `-race`: passes clean, including
`TestEngine_RealCrashRecovery`, `TestEngine_RealCrashRecovery_UpdateDelete`,
`TestTransactionCrashRecovery_UpdateDelete`,
`TestEngine_LineDat_RealCrashRecovery`, and both Raft partition tests
(`TestCluster_AsymmetricPartition_LeaderStaysStableNoSplitBrain`,
`TestCluster_NetworkPartition_MinorityCannotCommit_MajorityContinues`).
One unrelated pre-existing data race was found under `-race`
(`TestReportClusterStatusMetric` mutates `e.config` after the engine's
background `checkpointLoop` goroutine is already reading it -- a test
hygiene issue in that test file, not in `lockManager`/`docLockManager`
or any production code path) -- not fixed here, out of scope for this
pass, flagged for separate follow-up.

### What's still open

The "finer-grained locking" item from the previous section is now
narrower in scope: `INSERT`, `UPDATE`, and `DELETE` all use per-id
locking for the single-document case today. What's NOT yet
fine-grained: `InsertBatch`'s prepare phase still competes with
`RLock(lockKey)` holders only at the commit step (already addressed),
but the full-scan branch of `UPDATE`/`DELETE` (a WHERE clause that
doesn't reduce to `id = "<literal>"`) still takes the whole-block
exclusive lock, same as always -- unattempted here on purpose, same
reasoning as before: it needs a real design review (does a full scan
need to exclude single-id fast-path writers for a correctness reason,
or just for snapshot consistency Badger's own MVCC might already
provide?), not a quick patch, especially given two lock bugs already
turned up in the narrower change this pass made.
