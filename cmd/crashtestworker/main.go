// Command crashtestworker exists purely to be killed mid-write.
//
// It is not part of CaimanDB's public surface -- it's a test fixture for
// internal/caimandb's crash-recovery integration test (see
// crash_recovery_test.go), which needs a *separate OS process* actually
// dying to simulate a real crash. Abandoning an *Engine value from
// within the same Go test process doesn't do that: the process (and
// with it, Badger's directory lock and the WAL's open file handle) stays
// alive regardless of what the test's own variables point at, so a
// second Engine opened against the same DataRoot would just fail to
// acquire Badger's lock -- correctly, but not usefully, since that's not
// what a real crash leaves behind. A real OS process actually exiting
// (via Process.Kill(), which is a hard, unconditional termination on
// every OS Go supports -- SIGKILL-equivalent semantics on Windows too,
// not just Unix) is what releases those OS-level resources the way a
// genuine crash would, leaving whatever was actually flushed to disk at
// that instant and nothing more.
//
// It keeps inserting documents forever (or until -count is reached) and
// deliberately never calls Engine.Shutdown -- an orderly shutdown is
// plain "PROGRESS <n>" lines the parent test reads to know how far
// insertion got before it killed this process; there's no buffering to
// worry about flushing since fmt.Println writes straight to os.Stdout.
//
// -workload=mixed is a second mode, added for the UPDATE/DELETE
// per-document-lock crash test (transaction_update_delete_crash_test.go
// -- read that file's comment for the full protocol). It seeds a fixed
// pool of documents, then hammers them with concurrent UPDATE (Inc) and
// DELETE calls through the same WHERE id = "<literal>" fast path
// exercised by TestEngine_ConcurrentUpdateDelete_DifferentIDs, so a real
// SIGKILL can land mid-write on that exact code path instead of only
// mid-InsertBatch. The default "insert" workload's behavior and flags
// are unchanged so TestEngine_RealCrashRecovery keeps working exactly as
// before.
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"

	"caimandb/internal/caimandb"
	"caimandb/internal/caimandb/parse"
)

func main() {
	dataRoot := flag.String("dataroot", "", "DataRoot for the engine (required)")
	dbName := flag.String("db", "crashtest", "database name")
	block := flag.String("block", "block1", "block name")
	totalDocs := flag.Int("count", 1_000_000, "insert workload: stop after this many documents (mainly a safety cap; the parent test is expected to kill this process long before it's reached)")
	batchSize := flag.Int("batch", 20, "insert workload: documents per InsertBatch call")
	workload := flag.String("workload", "insert", "\"insert\" (default, original behavior) or \"mixed\" (seed docs, then concurrent UPDATE/DELETE by id)")
	seedCount := flag.Int("seed", 400, "mixed workload: number of documents to seed before starting update/delete traffic (split in half: first half is deleted exactly once each, second half is updated repeatedly)")
	workers := flag.Int("workers", 4, "mixed workload: number of concurrent update/delete goroutines")
	maxUpdates := flag.Int("max-updates", 1_000_000, "mixed workload: safety cap on total updates, mirroring -count for the insert workload -- the parent test is expected to kill this process long before it's reached")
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
	// Deliberately not "off": this process exists to be killed mid-write,
	// so the WAL needs to actually be durable on disk for there to be
	// anything for the parent test's recovery pass to replay. With
	// sync policy "off" every crash here would just be equivalent to
	// losing everything back to the last incidental OS flush, which
	// isn't the scenario worth testing.
	cfg.WALSyncPolicy = "always"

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

	if *workload == "mixed" {
		runMixedWorkload(e, *dbName, *block, *seedCount, *workers, *maxUpdates)
		return
	}
	runInsertWorkload(e, *dbName, *block, *totalDocs, *batchSize)
}

// runInsertWorkload is TestEngine_RealCrashRecovery's original workload,
// unchanged from before -workload existed.
func runInsertWorkload(e *caimandb.Engine, dbName, block string, totalDocs, batchSize int) {
	// Signals to the parent test that engine startup and DB/block
	// creation are done and the insert loop below is about to start --
	// so it knows a kill from this point on lands mid-workload, not
	// mid-startup.
	fmt.Println("READY")

	inserted := 0
	for inserted < totalDocs {
		n := batchSize
		if totalDocs-inserted < n {
			n = totalDocs - inserted
		}
		docs := make([]map[string]any, n)
		for i := range docs {
			docs[i] = map[string]any{"seq": inserted + i, "tag": "crashtest"}
		}
		ins, errs := e.InsertBatch(dbName, block, docs)
		if errs != 0 {
			fmt.Fprintf(os.Stderr, "ERROR: InsertBatch reported %d errors\n", errs)
			os.Exit(1)
		}
		inserted += int(ins)
		fmt.Printf("PROGRESS %d\n", inserted)
	}

	fmt.Println("DONE")
}

// runMixedWorkload seeds seedCount documents (printing "SEEDED <id>" for
// each one, since Insert generates ids the parent test has no other way
// to learn), splits them into two fixed pools -- deletePool (the first
// half, each deleted exactly once) and updatePool (the second half,
// incremented repeatedly and indefinitely) -- then runs workers
// goroutines pulling from both pools concurrently via the WHERE id =
// "<literal>" fast path, until either pool is exhausted or -max-updates
// is hit (mirroring -count's role for the insert workload: a safety cap
// far too high for the parent test to actually reach before killing
// this process).
//
// "PROGRESS_DELETE <n>" and "PROGRESS_UPDATE <n>" are cumulative counts
// of *confirmed* (already committed, already durable under
// WALSyncPolicy=always) operations, printed immediately after each one
// succeeds -- same contract as the insert workload's "PROGRESS <n>".
func runMixedWorkload(e *caimandb.Engine, dbName, block string, seedCount, workers, maxUpdates int) {
	if seedCount < 2 {
		seedCount = 2
	}
	ids := make([]string, 0, seedCount)
	for i := 0; i < seedCount; i++ {
		doc, err := e.Insert(dbName, block, map[string]any{"seq": i, "counter": 0.0})
		if err != nil {
			fmt.Fprintf(os.Stderr, "ERROR: seed Insert: %v\n", err)
			os.Exit(1)
		}
		ids = append(ids, doc.ID)
		fmt.Printf("SEEDED %s\n", doc.ID)
	}

	half := len(ids) / 2
	deleteQueue := make(chan string, len(ids[:half]))
	for _, id := range ids[:half] {
		deleteQueue <- id
	}
	close(deleteQueue)
	updatePool := ids[half:]

	// Signals to the parent test that seeding is done and every id has
	// been printed -- a kill from this point on lands mid update/delete
	// traffic, not mid-seed.
	fmt.Println("READY")

	var deleteCount, updateCount atomic.Int64
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				id, ok := <-deleteQueue
				if !ok {
					return
				}
				where := &parse.Expr{Kind: parse.KindCondition, Field: "id", Op: "=", Value: id}
				if _, err := e.Delete(dbName, block, nil, where); err != nil {
					fmt.Fprintf(os.Stderr, "ERROR: Delete %s: %v\n", id, err)
					continue
				}
				fmt.Printf("PROGRESS_DELETE %d\n", deleteCount.Add(1))
			}
		}()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerSeed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(workerSeed + 1_000_000))
			for {
				n := updateCount.Load()
				if n >= int64(maxUpdates) {
					return
				}
				id := updatePool[rng.Intn(len(updatePool))]
				where := &parse.Expr{Kind: parse.KindCondition, Field: "id", Op: "=", Value: id}
				_, err := e.Update(dbName, block, nil, where, caimandb.UpdateOp{
					Inc: map[string]float64{"counter": 1},
				})
				if err != nil {
					fmt.Fprintf(os.Stderr, "ERROR: Update %s: %v\n", id, err)
					continue
				}
				fmt.Printf("PROGRESS_UPDATE %d\n", updateCount.Add(1))
			}
		}(int64(w) + 1)
	}

	wg.Wait()
	fmt.Println("DONE")
}
