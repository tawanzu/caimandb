package caimandb

// TestEngine_RealCrashRecovery_UpdateDelete is
// TestEngine_RealCrashRecovery's sibling for the gap that review found:
// that test's worker (cmd/crashtestworker, -workload=insert, the
// default) only ever calls InsertBatch, so passing it says nothing
// about whether a real SIGKILL mid-write is safe for UPDATE or DELETE
// -- in particular, it says nothing about the per-document
// RLock(block)+Lock(id) fast path added to updateLocal/deleteLocal (see
// ops_local.go and TestEngine_ConcurrentUpdateDelete_DifferentIDs, which
// covers that same fast path but only under an orderly in-process
// goroutine test, never a real process actually dying).
//
// Protocol (see cmd/crashtestworker's runMixedWorkload for the worker
// side): the worker seeds N documents and prints "SEEDED <id>" for each
// (ids are engine-generated, so this is the only way this test learns
// them), splits them into two fixed, disjoint pools -- the first half
// queued for exactly one DELETE each, the second half hit repeatedly by
// concurrent UPDATE (Inc counter by 1) -- then prints "PROGRESS_DELETE
// <n>" / "PROGRESS_UPDATE <n>" after each confirmed (already durably
// committed under WALSyncPolicy=always) operation. This test waits for
// both counters to move, kills the process, then reopens the same
// DataRoot and checks two independent invariants a lock-scoping or
// WAL-ordering bug could break in different ways:
//
//   - delete pool: (seeded - stillPresent) must fall in
//     [finalObservedDeleteProgress, finalObservedDeleteProgress+workers]
//     -- the upper slack is for deletes that committed to Badger but
//     were killed before their progress line reached stdout, same
//     reasoning TestEngine_RealCrashRecovery already uses for
//     InsertBatch's "+batchSize" bound.
//   - update pool: every document must still exist (nothing in this
//     pool is ever deleted) and the *sum* of their counter fields --
//     not any single document's value, since which specific document a
//     given worker's random pick landed on isn't tracked -- must fall
//     in the equivalent [finalObservedUpdateProgress,
//     finalObservedUpdateProgress+workers] range.
//
// Run on its own when iterating (it builds the same worker binary as
// TestEngine_RealCrashRecovery and is comparably slower than this
// package's in-process tests):
//
//	go test ./internal/caimandb/ -run TestEngine_RealCrashRecovery_UpdateDelete -race -v
import (
	"bufio"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEngine_RealCrashRecovery_UpdateDelete(t *testing.T) {
	binPath := buildCrashTestWorker(t) // shared with crash_recovery_test.go

	dataRoot := t.TempDir()
	const dbName = "crashtest"
	const block = "block1"
	const seedCount = 400 // half deleted (200), half updated (200)
	const workers = 4

	cmd := exec.Command(binPath,
		"-dataroot", dataRoot,
		"-db", dbName,
		"-block", block,
		"-workload", "mixed",
		"-seed", strconv.Itoa(seedCount),
		"-workers", strconv.Itoa(workers),
	)
	var stderr strings.Builder
	cmd.Stderr = &stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe failed: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting crashtestworker failed: %v", err)
	}

	var ready atomic.Bool
	var lastDeleteProgress, lastUpdateProgress atomic.Int64
	var seedMu sync.Mutex
	var seededIDs []string
	scannerDone := make(chan struct{})

	go func() {
		defer close(scannerDone)
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "READY":
				ready.Store(true)
			case strings.HasPrefix(line, "SEEDED "):
				seedMu.Lock()
				seededIDs = append(seededIDs, strings.TrimPrefix(line, "SEEDED "))
				seedMu.Unlock()
			case strings.HasPrefix(line, "PROGRESS_DELETE "):
				if n, err := strconv.ParseInt(strings.TrimPrefix(line, "PROGRESS_DELETE "), 10, 64); err == nil {
					lastDeleteProgress.Store(n)
				}
			case strings.HasPrefix(line, "PROGRESS_UPDATE "):
				if n, err := strconv.ParseInt(strings.TrimPrefix(line, "PROGRESS_UPDATE "), 10, 64); err == nil {
					lastUpdateProgress.Store(n)
				}
			}
		}
	}()

	deadline := time.Now().Add(30 * time.Second)
	for !ready.Load() {
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("crashtestworker never printed READY within 30s; stderr:\n%s", stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Wait until both pools have seen real traffic -- killing before
	// either counter moves wouldn't be exercising the fast path's crash
	// safety, just startup.
	const minOpsBeforeKill = 20
	deadline = time.Now().Add(30 * time.Second)
	for lastDeleteProgress.Load() < minOpsBeforeKill || lastUpdateProgress.Load() < minOpsBeforeKill {
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("crashtestworker only reached delete=%d update=%d within 30s (wanted >= %d each); stderr:\n%s",
				lastDeleteProgress.Load(), lastUpdateProgress.Load(), minOpsBeforeKill, stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("Process.Kill failed: %v", err)
	}

	<-scannerDone
	waitErr := cmd.Wait()
	if waitErr == nil {
		t.Fatalf("cmd.Wait() returned nil error after Process.Kill() -- the worker exited on its own instead of being killed, so this run didn't actually test a crash")
	}

	finalDeleteProgress := lastDeleteProgress.Load()
	finalUpdateProgress := lastUpdateProgress.Load()
	if finalDeleteProgress < minOpsBeforeKill || finalUpdateProgress < minOpsBeforeKill {
		t.Fatalf("finalDeleteProgress=%d finalUpdateProgress=%d somehow lower than the minimum already waited for (%d) -- scanner goroutine bug",
			finalDeleteProgress, finalUpdateProgress, minOpsBeforeKill)
	}

	seedMu.Lock()
	ids := append([]string(nil), seededIDs...)
	seedMu.Unlock()
	if len(ids) != seedCount {
		t.Fatalf("expected %d SEEDED lines, got %d -- worker didn't finish seeding before being killed (raise minOpsBeforeKill's wait margin, or this run got unlucky)", seedCount, len(ids))
	}
	half := len(ids) / 2
	deletePoolIDs := ids[:half]
	updatePoolIDs := ids[half:]

	// --- recovery: open a brand new Engine on the same, now-abandoned DataRoot ---
	cfg := DefaultConfig()
	cfg.DataRoot = dataRoot
	cfg.AutoCluster = false
	cfg.AutoSplitEnabled = false
	cfg.AutoMergeEnabled = false
	cfg.LargeDocThreshold = 0
	cfg.WALSyncPolicy = "always" // match the worker's config
	cfg.CacheMB = 64
	cfg.L2CacheMB = 64

	e := NewEngine(cfg)
	defer e.Shutdown()

	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB after crash failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock after crash failed: %v", err)
	}

	// --- delete pool: how many actually got removed? ---
	var stillPresent int64
	for _, id := range deletePoolIDs {
		if _, ok := e.FindByID(dbName, block, id); ok {
			stillPresent++
		}
	}
	recoveredDeletes := int64(len(deletePoolIDs)) - stillPresent
	maxPlausibleDeletes := finalDeleteProgress + int64(workers)
	if recoveredDeletes < finalDeleteProgress {
		t.Errorf("recovered delete count %d is below finalDeleteProgress=%d -- a confirmed delete didn't survive the crash", recoveredDeletes, finalDeleteProgress)
	}
	if recoveredDeletes > maxPlausibleDeletes {
		t.Errorf("recovered delete count %d exceeds the maximum plausible %d (finalDeleteProgress=%d + %d in-flight workers)", recoveredDeletes, maxPlausibleDeletes, finalDeleteProgress, workers)
	}

	// --- update pool: every document must still exist, and their
	// counters (summed, since which worker touched which document
	// isn't individually tracked) must land in the same kind of
	// plausible range. ---
	var summedCounter float64
	for _, id := range updatePoolIDs {
		doc, ok := e.FindByID(dbName, block, id)
		if !ok {
			t.Errorf("update-pool doc %s missing after crash recovery -- it was never queued for deletion, so it must survive", id)
			continue
		}
		switch c := doc.Data["counter"].(type) {
		case float64:
			summedCounter += c
		default:
			t.Errorf("update-pool doc %s: counter field is %T (%v), want a number -- looks corrupted rather than merely stale", id, doc.Data["counter"], doc.Data["counter"])
		}
	}
	recoveredUpdates := int64(summedCounter)
	maxPlausibleUpdates := finalUpdateProgress + int64(workers)
	if recoveredUpdates < finalUpdateProgress {
		t.Errorf("summed update-pool counter %d is below finalUpdateProgress=%d -- a confirmed update didn't survive the crash", recoveredUpdates, finalUpdateProgress)
	}
	if recoveredUpdates > maxPlausibleUpdates {
		t.Errorf("summed update-pool counter %d exceeds the maximum plausible %d (finalUpdateProgress=%d + %d in-flight workers)", recoveredUpdates, maxPlausibleUpdates, finalUpdateProgress, workers)
	}

	// The engine must be immediately usable after recovery, not just
	// report consistent counts -- confirm a fresh write actually goes
	// through and is immediately readable back via the same id-equality
	// fast path this test is about.
	fresh, err := e.Insert(dbName, block, map[string]any{"tag": "post_recovery"})
	if err != nil {
		t.Fatalf("Insert after crash recovery failed: %v", err)
	}
	if _, ok := e.FindByID(dbName, block, fresh.ID); !ok {
		t.Errorf("post-recovery Insert %s not found via FindByID -- fast path may not be reading its own writes right after recovery", fresh.ID)
	}

	t.Logf("crash recovery (update/delete): worker confirmed delete=%d update=%d before being killed; recovered deletes=%d, summed update counter=%d",
		finalDeleteProgress, finalUpdateProgress, recoveredDeletes, recoveredUpdates)
	if stderr.Len() > 0 {
		t.Logf("crashtestworker stderr:\n%s", stderr.String())
	}
}
