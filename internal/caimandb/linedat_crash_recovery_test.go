package caimandb

// TestEngine_LineDat_RealCrashRecovery is LineDat's counterpart to
// TestEngine_RealCrashRecovery (crash_recovery_test.go): that test proves
// the direct, fully-synchronous Badger+WAL commit path survives a real
// process kill. This one proves the same thing for LineDat (linedat.go) --
// CaimanDB's default INSERT fast path for standalone installations
// (InsertFast/InsertBatchViaLineDat) -- which has its own separate
// durability mechanism (an on-disk journal, acknowledged before the
// document ever reaches Badger, replayed on the next startup) that the
// original test's coverage does not exercise at all: InsertBatch/
// insertBatchLocalDetailed never touch LineDat.
//
// Same reasoning as crash_recovery_test.go for why this has to build and
// run cmd/linedatcrashworker as a genuine separate OS process and kill it
// with Process.Kill(): abandoning an *Engine value from inside this test
// process leaves its OS-level resources (LineDat's journal file handles,
// Badger's directory lock) alive, which isn't what a real crash leaves
// behind.
//
// The scenario specifically worth killing into is a document that is
// durably journaled by LineDat (EnqueueBatch has already returned,
// acknowledging it) but has NOT yet reached Badger -- still sitting only in
// the temporary in-memory queue and on-disk journal when the kill lands.
// That is the actual trust gap LineDat's design doc comment claims to
// close ("every accepted document is appended to an on-disk journal before
// being handed back to the caller... newLineDat replays that journal on
// the next startup"); a kill that only ever lands after every enqueued
// document has already made it to Badger wouldn't test that claim at all.
// cmd/linedatcrashworker is configured to make the drain deliberately
// slower than the enqueue rate (small LineDatBatchSize/LineDatDrainWorkers
// against a larger per-call batch) so a real backlog builds up, and reports
// its current LineDatStats()["pending"] via "PENDING <n>" lines so this
// test can confirm that backlog exists before killing.
//
// This needs `go` on PATH to build the worker binary (same requirement
// `go test` itself already has) and, like TestEngine_RealCrashRecovery,
// takes noticeably longer than this package's other tests. Run it on its
// own when iterating:
//
//	go test ./internal/caimandb/ -run TestEngine_LineDat_RealCrashRecovery -race -v
import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func buildLinedatCrashWorker(t *testing.T) string {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller(0) failed -- can't locate repo root to build cmd/linedatcrashworker")
	}
	// thisFile is .../<repoRoot>/internal/caimandb/linedat_crash_recovery_test.go
	repoRoot := filepath.Dir(filepath.Dir(filepath.Dir(thisFile)))
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		t.Fatalf("computed repo root %q doesn't contain go.mod (got there via runtime.Caller(0) on %q): %v", repoRoot, thisFile, err)
	}

	binName := "linedatcrashworker"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)

	build := exec.Command("go", "build", "-o", binPath, "./cmd/linedatcrashworker")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building cmd/linedatcrashworker failed: %v\n%s", err, out)
	}
	return binPath
}

func TestEngine_LineDat_RealCrashRecovery(t *testing.T) {
	binPath := buildLinedatCrashWorker(t)

	dataRoot := t.TempDir()
	const dbName = "linedatcrashtest"
	const block = "block1"
	const batchSize = 300 // must match cmd/linedatcrashworker's -batch default

	cmd := exec.Command(binPath,
		"-dataroot", dataRoot,
		"-db", dbName,
		"-block", block,
		"-batch", strconv.Itoa(batchSize),
	)
	var stderr strings.Builder
	cmd.Stderr = &stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe failed: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting linedatcrashworker failed: %v", err)
	}

	var ready atomic.Bool
	var lastProgress atomic.Int64
	var lastPending atomic.Int64
	scannerDone := make(chan struct{})

	go func() {
		defer close(scannerDone)
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "READY":
				ready.Store(true)
			case strings.HasPrefix(line, "PROGRESS "):
				n, err := strconv.ParseInt(strings.TrimPrefix(line, "PROGRESS "), 10, 64)
				if err == nil {
					lastProgress.Store(n)
				}
			case strings.HasPrefix(line, "PENDING "):
				n, err := strconv.ParseInt(strings.TrimPrefix(line, "PENDING "), 10, 64)
				if err == nil {
					lastPending.Store(n)
				}
			}
			// "DONE" is only ever reached if -count is hit, which the
			// worker's default is far too high for this test to reach
			// before killing it; no case needed for it here.
		}
	}()

	// Wait for the worker to finish engine startup + CreateDB/CreateBlock +
	// LineDat init (signaled by "READY") before expecting any enqueues to
	// happen.
	deadline := time.Now().Add(30 * time.Second)
	for !ready.Load() {
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("linedatcrashworker never printed READY within 30s; stderr:\n%s", stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Wait until it has both (a) accepted a meaningful number of documents
	// and (b) actually built up a real backlog in LineDat's temporary
	// queue (pending > 0) -- (b) is what proves the kill below can land on
	// a document that only exists in the journal, not yet in Badger, which
	// is the whole point of this test over the existing direct-path one.
	const minAcceptedBeforeKill = 3 * batchSize
	deadline = time.Now().Add(30 * time.Second)
	for lastProgress.Load() < int64(minAcceptedBeforeKill) || lastPending.Load() == 0 {
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("linedatcrashworker didn't reach progress>=%d with a nonzero backlog within 30s (progress=%d, pending=%d); stderr:\n%s",
				minAcceptedBeforeKill, lastProgress.Load(), lastPending.Load(), stderr.String())
		}
		time.Sleep(2 * time.Millisecond)
	}

	// The actual crash: an unconditional, immediate kill while the worker
	// is (almost certainly) still mid-loop, with real backlog sitting only
	// in LineDat's journal at this instant.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("Process.Kill failed: %v", err)
	}

	// Per os/exec's documented contract for StdoutPipe: it's incorrect to
	// call Wait before all reads from the pipe have completed. The worker
	// is dead (or dying) after Kill(), so its stdout will reach EOF on its
	// own almost immediately -- this just waits for that rather than
	// racing it.
	<-scannerDone
	waitErr := cmd.Wait()
	if waitErr == nil {
		t.Fatalf("cmd.Wait() returned nil error after Process.Kill() -- the worker exited on its own instead of being killed, so this run didn't actually test a crash")
	}

	// Trustworthy upper bound: everything the worker's stdout ever
	// contained, now that the pipe has been fully drained to EOF. Unlike a
	// value read before Kill() above, no buffered-but-unread line can be
	// hiding after this point.
	finalObservedProgress := lastProgress.Load()
	if finalObservedProgress < int64(minAcceptedBeforeKill) {
		t.Fatalf("finalObservedProgress=%d is somehow lower than the minimum we already waited for (%d) -- scanner goroutine bug",
			finalObservedProgress, minAcceptedBeforeKill)
	}

	// --- recovery: open a brand new Engine on the same, now-abandoned DataRoot ---
	// NewEngine itself replays each LineDat shard's journal (recoverShard)
	// and starts the background drain (see engine_main.go) -- no separate
	// "recover LineDat" step to call here, same as WAL recovery above it.
	cfg := DefaultConfig()
	cfg.DataRoot = dataRoot
	cfg.AutoCluster = false
	cfg.AutoSplitEnabled = false
	cfg.AutoMergeEnabled = false
	cfg.LargeDocThreshold = 0
	cfg.WALSyncPolicy = "always" // match the worker's config
	// See the matching comment in newConcurrencyTestEngine
	// (ops_insert_concurrency_test.go).
	cfg.CacheMB = 64
	cfg.L2CacheMB = 64

	cfg.LineDatEnabled = true
	// Deliberately NOT throttled this time (unlike the worker's config):
	// recovery should drain the recovered backlog quickly so this test
	// isn't needlessly slow, and a fast drain here doesn't weaken what's
	// being tested -- the crash-safety property is about what survives to
	// be recovered, not about how quickly recovery finishes.

	e := NewEngine(cfg)
	defer e.Shutdown()

	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB after crash failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock after crash failed: %v", err)
	}

	// Wait for LineDat to finish transferring every recovered document
	// into permanent storage before checking Count -- otherwise a
	// still-pending document would correctly not show up yet and this
	// test would be checking the wrong moment.
	drainDeadline := time.Now().Add(30 * time.Second)
	for {
		stats := e.LineDatStats()
		pending, _ := stats["pending"].(int64)
		if pending == 0 {
			break
		}
		if time.Now().After(drainDeadline) {
			t.Fatalf("LineDat backlog did not fully drain within 30s after recovery (pending=%d) -- recovered documents are stuck, not just delayed", pending)
		}
		time.Sleep(10 * time.Millisecond)
	}

	stats := e.LineDatStats()
	if dropped, _ := stats["dropped"].(int64); dropped != 0 {
		t.Errorf("LineDat dropped %d recovered document(s) instead of committing them -- these documents were durably acknowledged before the crash and should never be dropped", dropped)
	}

	recoveredCount, err := e.Count(dbName, block, nil, nil)
	if err != nil {
		t.Fatalf("Count after crash recovery failed: %v", err)
	}

	// Core invariant: nothing EnqueueBatch already durably acknowledged
	// (returned as "inserted", meaning fsynced into LineDat's journal) may
	// be lost, no matter whether it had already reached Badger or was
	// still sitting only in the journal at the instant of the kill.
	if recoveredCount < finalObservedProgress {
		t.Errorf("recovered document count %d is less than finalObservedProgress %d -- LineDat's journal lost documents it had already durably acknowledged, defeating its entire crash-safety guarantee",
			recoveredCount, finalObservedProgress)
	}

	// Each EnqueueBatch call's journal write is one buffered write +
	// one fsync for the whole batch under a single lock (see appendPut) --
	// so, mirroring TestEngine_RealCrashRecovery's equivalent check for the
	// direct path, a batch either lands in the journal completely or not
	// at all. recoveredCount can exceed finalObservedProgress by at most
	// one such in-flight batch (fully journaled, but killed before its own
	// "PROGRESS" line reached the pipe) -- never by more, and never by a
	// partial one.
	maxPlausible := finalObservedProgress + int64(batchSize)
	if recoveredCount > maxPlausible {
		t.Errorf("recovered document count %d exceeds the maximum plausible %d (finalObservedProgress=%d + one in-flight batch) -- more data survived than the crash should have allowed",
			recoveredCount, maxPlausible, finalObservedProgress)
	}
	if diff := recoveredCount - finalObservedProgress; diff%int64(batchSize) != 0 {
		t.Errorf("recovered document count %d is not finalObservedProgress %d plus a whole number of batches (diff=%d, batchSize=%d) -- a batch was torn by the crash instead of LineDat's journal write being all-or-nothing",
			recoveredCount, finalObservedProgress, diff, batchSize)
	}

	// The engine -- and LineDat specifically -- must be immediately usable
	// after recovery, not just report a count.
	postRecoveryInserted, postRecoveryErrs := e.InsertBatchViaLineDat(dbName, block, []map[string]any{{"tag": "post_recovery"}})
	if postRecoveryErrs != 0 || postRecoveryInserted != 1 {
		t.Errorf("InsertBatchViaLineDat after crash recovery failed: inserted=%d errs=%d", postRecoveryInserted, postRecoveryErrs)
	}

	t.Logf("LineDat crash recovery: worker confirmed progress=%d before being killed, recovered %d documents (+1 post-recovery insert)", finalObservedProgress, recoveredCount)
	if stderr.Len() > 0 {
		t.Logf("linedatcrashworker stderr:\n%s", stderr.String())
	}
}
