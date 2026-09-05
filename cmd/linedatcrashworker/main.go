// Command linedatcrashworker exists purely to be killed mid-write while
// inserting through LineDat (see internal/caimandb/linedat.go) -- CaimanDB's
// default INSERT fast path (InsertFast/InsertBatchViaLineDat) for standalone
// installations.
//
// This is LineDat's counterpart to cmd/crashtestworker: that worker exercises
// the direct, fully-synchronous Badger+WAL commit path
// (InsertBatch/insertBatchLocalDetailed). This one exercises the extra hop in
// front of it -- LineDat's own on-disk journal and background drain -- which
// has its own crash-safety story (see linedat_crash_recovery_test.go for why
// that story needs its own real-process kill test instead of trusting the
// original worker's coverage to imply it). Same reasoning as
// cmd/crashtestworker's doc comment for why this has to be a genuinely
// separate OS process: only Process.Kill() actually releases the journal
// files' and Badger's OS-level handles the way a real crash would, leaving
// on disk exactly whatever had actually landed at that instant and nothing
// more.
//
// It deliberately configures LineDat to drain *slower* than it enqueues
// (small -linedat-batch-size, few -linedat-drain-workers, against a larger
// -batch per EnqueueBatch call) so a real backlog of documents piles up in
// the temporary in-memory/on-disk queue -- sitting only in LineDat's journal,
// not yet anywhere in Badger -- which is the specific case worth killing
// into: proving the journal-replay path, not just the (already-covered)
// direct WAL path. Periodically prints "PENDING <n>" (current
// LineDatStats()["pending"]) so the parent test can confirm a real backlog
// exists before it kills this process, not just that some batches happened
// to already be fully committed.
//
// "PROGRESS <n>" is printed after each EnqueueBatch call returns, and means
// exactly what EnqueueBatch's doc comment says: durably accepted into
// LineDat's own journal (fsynced) and guaranteed to eventually reach
// permanent storage -- not "already committed to Badger". That is the exact
// guarantee this worker exists to put to a real test.
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"caimandb/internal/caimandb"
)

func main() {
	dataRoot := flag.String("dataroot", "", "DataRoot for the engine (required)")
	dbName := flag.String("db", "linedatcrashtest", "database name")
	block := flag.String("block", "block1", "block name")
	totalDocs := flag.Int("count", 10_000_000, "stop after this many accepted documents (safety cap; the parent test is expected to kill this process long before it's reached)")
	batchSize := flag.Int("batch", 300, "documents per EnqueueBatch call -- kept larger than -linedat-batch-size so enqueueing keeps outrunning the drain and a real backlog builds up")
	linedatBatchSize := flag.Int("linedat-batch-size", 10, "LineDatBatchSize: documents per single drain commit -- kept small so the background drain is slower than this worker's enqueue rate")
	linedatDrainWorkers := flag.Int("linedat-drain-workers", 1, "LineDatDrainWorkers: size of the background drain pool -- kept small (default 1) for the same reason")
	flag.Parse()

	if *dataRoot == "" {
		fmt.Fprintln(os.Stderr, "ERROR: -dataroot is required")
		os.Exit(2)
	}

	cfg := caimandb.DefaultConfig()
	cfg.DataRoot = *dataRoot
	cfg.AutoCluster = false
	cfg.AutoSplitEnabled = false
	cfg.AutoMergeEnabled = false
	cfg.LargeDocThreshold = 0
	// Same rationale as cmd/crashtestworker: the underlying Badger/WAL
	// commit path a drained document eventually takes needs to actually be
	// durable on disk for the parent test's recovery pass to have anything
	// meaningful to replay through it, once LineDat hands a batch off to
	// insertBatchLocalDetailed.
	cfg.WALSyncPolicy = "always"

	cfg.LineDatEnabled = true
	cfg.LineDatBatchSize = *linedatBatchSize
	cfg.LineDatDrainWorkers = *linedatDrainWorkers
	// Keep the flush loop brisk so the small drain pool above is actually
	// the bottleneck (the thing this worker wants to prove survives a
	// crash), not an artificially slow ticker.
	cfg.LineDatFlushInterval = 10 * time.Millisecond

	e := caimandb.NewEngine(cfg)
	// meant to be killed, not to exit cleanly.

	if err := e.CreateDB(*dbName); err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: CreateDB: %v\n", err)
		os.Exit(1)
	}
	if err := e.CreateBlock(*dbName, *block); err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: CreateBlock: %v\n", err)
		os.Exit(1)
	}

	// Signals to the parent test that engine startup, DB/block creation,
	// and LineDat initialization are done and the enqueue loop below is
	// about to start -- so it knows a kill from this point on lands
	// mid-workload, not mid-startup.
	fmt.Println("READY")

	go reportPending(e)

	accepted := 0
	for accepted < *totalDocs {
		n := *batchSize
		if *totalDocs-accepted < n {
			n = *totalDocs - accepted
		}
		docs := make([]map[string]any, n)
		for i := range docs {
			docs[i] = map[string]any{"seq": accepted + i, "tag": "linedat_crashtest"}
		}
		ins, errs := e.InsertBatchViaLineDat(*dbName, *block, docs)
		if errs != 0 {
			fmt.Fprintf(os.Stderr, "ERROR: InsertBatchViaLineDat reported %d errors\n", errs)
			os.Exit(1)
		}
		accepted += int(ins)
		fmt.Printf("PROGRESS %d\n", accepted)
	}

	fmt.Println("DONE")
}

// reportPending periodically prints LineDat's current pending-document
// count so the parent test can confirm a genuine backlog (documents
// journaled but not yet committed to Badger) exists before it kills this
// process -- proving the journal-replay path actually gets exercised,
// rather than every document happening to already be safely inside Badger
// by the time the kill lands.
func reportPending(e *caimandb.Engine) {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		stats := e.LineDatStats()
		pending, _ := stats["pending"].(int64)
		fmt.Printf("PENDING %d\n", pending)
	}
}
