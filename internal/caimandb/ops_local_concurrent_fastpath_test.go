package caimandb

import (
	"sync"
	"sync/atomic"
	"testing"

	"caimandb/internal/caimandb/parse"
)

// TestEngine_ConcurrentUpdateDelete_DifferentIDs is the test the
// singleIDEquality fast-path locking change (see updateLocal/deleteLocal
// in ops_local.go) was made for: many goroutines running UPDATE/DELETE
// against *different* document ids in the *same* block at the same time.
// Before that change, every one of these calls serialized behind a
// single exclusive block-wide lock; now the fast path only takes an
// RLock on the block plus an exclusive lock scoped to just the one id
// being touched, so calls to different ids should run concurrently.
//
// This checks three things a lock-scoping bug could break in different
// ways:
//   - no error and no deadlock from any goroutine;
//   - the final document count and each document's field value are
//     exactly what the sequence of updates/deletes should produce --
//     this is what would catch two goroutines racing on the SAME
//     document instead of only running concurrently on different ones,
//     and what would catch the block metadata (DocCount) update race
//     the change also had to close (see metaLockKey in ops_local.go);
//   - run with -race, which is what actually catches an unsynchronized
//     access, not the counts above alone:
//     go test ./internal/caimandb/ -run TestEngine_ConcurrentUpdateDelete_DifferentIDs -race -v
func TestEngine_ConcurrentUpdateDelete_DifferentIDs(t *testing.T) {
	e := newConcurrencyTestEngine(t)

	const dbName = "concurrent_update_delete"
	const block = "block1"
	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock failed: %v", err)
	}

	const totalDocs = 200
	const toDelete = 80 // ids [0, toDelete) get deleted; [toDelete, totalDocs) get updated

	ids := make([]string, totalDocs)
	for i := 0; i < totalDocs; i++ {
		doc, err := e.Insert(dbName, block, map[string]any{
			"seq":     i,
			"counter": 0,
		})
		if err != nil {
			t.Fatalf("Insert %d failed: %v", i, err)
		}
		ids[i] = doc.ID
	}

	var wg sync.WaitGroup
	var updateErrors, deleteErrors int64

	// Every goroutine here hits a *different* id via the WHERE id =
	// "<literal>" fast path (singleIDEquality), which is exactly the
	// concurrency pattern the lock-scoping change targets -- N
	// independent single-document writers on one block, not one writer
	// doing a full scan.
	for i := 0; i < toDelete; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			where := &parse.Expr{
				Kind:  parse.KindCondition,
				Field: "id",
				Op:    "=",
				Value: id,
			}
			n, err := e.Delete(dbName, block, nil, where)
			if err != nil || n != 1 {
				atomic.AddInt64(&deleteErrors, 1)
			}
		}(ids[i])
	}
	for i := toDelete; i < totalDocs; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			where := &parse.Expr{
				Kind:  parse.KindCondition,
				Field: "id",
				Op:    "=",
				Value: id,
			}
			n, err := e.Update(dbName, block, nil, where, UpdateOp{
				Set: map[string]any{"touched": true},
			})
			if err != nil || n != 1 {
				atomic.AddInt64(&updateErrors, 1)
			}
		}(ids[i])
	}
	wg.Wait()

	if updateErrors > 0 {
		t.Errorf("%d/%d concurrent updates failed or matched the wrong count", updateErrors, totalDocs-toDelete)
	}
	if deleteErrors > 0 {
		t.Errorf("%d/%d concurrent deletes failed or matched the wrong count", deleteErrors, toDelete)
	}

	// Every deleted id must be gone; every updated id must carry the
	// update and must NOT have been touched by any other goroutine's
	// write (each goroutine only ever addresses its own id via the
	// fast path, so a document showing up with the wrong content would
	// mean two goroutines' per-id locks didn't actually keep them
	// apart).
	for i := 0; i < toDelete; i++ {
		if _, ok := e.FindByID(dbName, block, ids[i]); ok {
			t.Errorf("doc %s: expected deleted, still found", ids[i])
		}
	}
	for i := toDelete; i < totalDocs; i++ {
		doc, ok := e.FindByID(dbName, block, ids[i])
		if !ok {
			t.Errorf("doc %s: expected present after update, not found", ids[i])
			continue
		}
		if touched, _ := doc.Data["touched"].(bool); !touched {
			t.Errorf("doc %s: expected touched=true after update, got %v", ids[i], doc.Data["touched"])
		}
	}

	// The metaLockKey change exists specifically so this count is exact
	// even though the deletes above ran concurrently -- a lost update to
	// meta.DocCount would show up here as a value that doesn't match the
	// actual surviving document count checked above.
	meta, err := e.dirMgr.LoadBlockMeta(dbName, block)
	if err != nil {
		t.Fatalf("LoadBlockMeta failed: %v", err)
	}
	wantCount := int64(totalDocs - toDelete)
	if meta.DocCount != wantCount {
		t.Errorf("block DocCount = %d, want %d (totalDocs=%d - toDelete=%d)", meta.DocCount, wantCount, totalDocs, toDelete)
	}

	if n, err := e.Count(dbName, block, nil, nil); err != nil {
		t.Errorf("Count failed: %v", err)
	} else if n != wantCount {
		t.Errorf("Count() = %d, want %d", n, wantCount)
	}
}
