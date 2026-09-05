package caimandb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"caimandb/internal/caimandb/parse"
)

// TestEngine_ConcurrentInsertUpdateDelete_MixedDifferentIDs is the test the
// insertWithIDLocal/insertBatchLocalDetailed lock-scoping change (see
// ops_local.go/ops_insert.go) was made for: many goroutines INSERTing brand
// new ids while other goroutines UPDATE/DELETE *different*, pre-existing
// ids in the very same block, all at the same time. Before this change,
// every INSERT took an exclusive block-wide lock that queued behind every
// concurrent UPDATE/DELETE fast-path RLock holder (see
// docs/load-testing-findings.md); now INSERT takes the same RLock(block)+
// Lock(id) pattern UPDATE/DELETE's fast path already uses, so none of
// these three should serialize against each other unless they touch the
// same id.
//
// This checks the same three things
// TestEngine_ConcurrentUpdateDelete_DifferentIDs checks, plus one more
// specific to this change:
//   - no error and no deadlock from any goroutine;
//   - the final document count and each surviving document's field value
//     are exactly what the sequence of inserts/updates/deletes should
//     produce;
//   - the block metadata (DocCount) matches the real count exactly --
//     this is what would catch two concurrent INSERT batches racing on
//     metaLockKey, or an INSERT racing an UPDATE/DELETE's own metaLockKey
//     use;
//   - run with -race, which is what actually catches an unsynchronized
//     access to l1Cache/shardMgr/FLEX-COLUMN/secondary-index state, not
//     the counts above alone:
//     go test ./internal/caimandb/ -run TestEngine_ConcurrentInsertUpdateDelete_MixedDifferentIDs -race -v
func TestEngine_ConcurrentInsertUpdateDelete_MixedDifferentIDs(t *testing.T) {
	e := newConcurrencyTestEngine(t)

	const dbName = "concurrent_insert_update_delete"
	const block = "block1"
	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock failed: %v", err)
	}

	const preExisting = 200
	const toDelete = 80 // ids [0, toDelete) get deleted; [toDelete, preExisting) get updated
	const toInsert = 200

	ids := make([]string, preExisting)
	for i := 0; i < preExisting; i++ {
		doc, err := e.Insert(dbName, block, map[string]any{
			"seq":     i,
			"counter": 0,
		})
		if err != nil {
			t.Fatalf("seed Insert %d failed: %v", i, err)
		}
		ids[i] = doc.ID
	}

	var wg sync.WaitGroup
	var updateErrors, deleteErrors, insertErrors int64
	insertedIDs := make([]string, toInsert)

	for i := 0; i < toDelete; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			where := &parse.Expr{Kind: parse.KindCondition, Field: "id", Op: "=", Value: id}
			n, err := e.Delete(dbName, block, nil, where)
			if err != nil || n != 1 {
				atomic.AddInt64(&deleteErrors, 1)
			}
		}(ids[i])
	}
	for i := toDelete; i < preExisting; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			where := &parse.Expr{Kind: parse.KindCondition, Field: "id", Op: "=", Value: id}
			n, err := e.Update(dbName, block, nil, where, UpdateOp{
				Set: map[string]any{"counter": 1},
			})
			if err != nil || n != 1 {
				atomic.AddInt64(&updateErrors, 1)
			}
		}(ids[i])
	}
	// Every goroutine here INSERTs a brand new document (auto-generated
	// id, the InsertFast/turbo hot path, same as handleInsert's plain
	// INSERT <block> {...}), concurrently with the UPDATE/DELETE
	// goroutines above touching different, pre-existing ids.
	for i := 0; i < toInsert; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			doc, err := e.Insert(dbName, block, map[string]any{
				"seq":  1000 + idx,
				"kind": "fresh",
			})
			if err != nil {
				atomic.AddInt64(&insertErrors, 1)
				return
			}
			insertedIDs[idx] = doc.ID
		}(i)
	}

	wg.Wait()

	if updateErrors != 0 {
		t.Errorf("%d update errors", updateErrors)
	}
	if deleteErrors != 0 {
		t.Errorf("%d delete errors", deleteErrors)
	}
	if insertErrors != 0 {
		t.Errorf("%d insert errors", insertErrors)
	}

	// Every inserted id must be unique and non-empty -- catches a
	// docLockKey collision letting two goroutines silently overwrite
	// each other's document under the same key.
	seen := make(map[string]bool, toInsert)
	for i, id := range insertedIDs {
		if id == "" {
			t.Fatalf("insert %d: empty id returned with no error", i)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q returned by two different Insert calls", id)
		}
		seen[id] = true
	}

	wantCount := int64((preExisting - toDelete) + toInsert)

	for i := toDelete; i < preExisting; i++ {
		doc, ok := e.FindByID(dbName, block, ids[i])
		if !ok {
			t.Errorf("FindByID(%s) after update: not found", ids[i])
			continue
		}
		if doc.Data["counter"] != float64(1) {
			t.Errorf("doc %s: counter = %v, want 1", ids[i], doc.Data["counter"])
		}
	}
	for i := 0; i < toDelete; i++ {
		if _, ok := e.FindByID(dbName, block, ids[i]); ok {
			t.Errorf("doc %s: still present after delete", ids[i])
		}
	}
	for i, id := range insertedIDs {
		doc, ok := e.FindByID(dbName, block, id)
		if !ok {
			t.Errorf("FindByID(%s) for freshly inserted doc %d: not found", id, i)
			continue
		}
		if doc.Data["kind"] != "fresh" {
			t.Errorf("doc %s: kind = %v, want \"fresh\"", id, doc.Data["kind"])
		}
	}

	meta, err := e.dirMgr.EnsureBlockMeta(dbName, block)
	if err != nil {
		t.Fatalf("EnsureBlockMeta: %v", err)
	}
	if meta.DocCount != wantCount {
		t.Errorf("block metadata DocCount = %d, want %d (metaLockKey race between INSERT and UPDATE/DELETE bookkeeping)", meta.DocCount, wantCount)
	}
}

// TestEngine_InsertWithID_ForcedBlockDocShardCollision reproduces the bug
// TestManualConcurrentCRUDLoad's hang actually turned out to be (see
// docs/load-testing-findings.md): not two document ids colliding with
// each other, but ONE document id whose docLockKey happens to land on the
// exact same shard as its own block's lockKey. Before docLockManager was
// split out into its own shard array, that meant one goroutine's
// RLock(lockKey) and Lock(docLockKey) resolved to the identical
// *sync.RWMutex -- an un-upgradeable, permanent self-deadlock, not just a
// slow path. This happens for roughly 1 in 100000 ids by construction, so
// no realistic amount of random ids in a normal test is likely to hit it
// (this session's own TestManualConcurrentCRUDLoad run needed on the
// order of tens of thousands of distinct ids before it did) -- this test
// finds a real id that collides on purpose instead of hoping for one.
func TestEngine_InsertWithID_ForcedBlockDocShardCollision(t *testing.T) {
	e := newConcurrencyTestEngine(t)

	const dbName = "forced_block_doc_collision"
	const block = "block1"
	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock failed: %v", err)
	}

	lockKey := dbName + "\x00" + block
	blockShard := e.lockManager.ShardIndexFor(lockKey)

	var collidingID string
	for i := 0; i < 500000; i++ {
		id := fmt.Sprintf("id-%d", i)
		if e.docLockManager.ShardIndexFor(lockKey+"\x00id\x00"+id) == blockShard {
			collidingID = id
			break
		}
	}
	if collidingID == "" {
		t.Fatalf("couldn't find a colliding id in 500000 tries -- lock sharding may have changed")
	}

	done := make(chan struct{})
	var insertErr error
	go func() {
		_, insertErr = e.insertWithID(dbName, block, collidingID, map[string]any{"tag": "collision"})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("self-deadlock: insertWithID(%q), whose docLockKey shares a shard with its own block's lockKey, never returned", collidingID)
	}
	if insertErr != nil {
		t.Errorf("insertWithID(%q): %v", collidingID, insertErr)
	}

	// Same check against updateLocal's fast path, which has the exact
	// same RLock(lockKey)+Lock(docLockKey) shape.
	done2 := make(chan struct{})
	var updateErr error
	go func() {
		_, updateErr = e.Update(dbName, block, nil,
			mustParseWhereID(t, collidingID), UpdateOp{Set: map[string]any{"tag": "updated"}})
		close(done2)
	}()
	select {
	case <-done2:
	case <-time.After(10 * time.Second):
		t.Fatalf("self-deadlock: Update on id %q, whose docLockKey shares a shard with its own block's lockKey, never returned", collidingID)
	}
	if updateErr != nil {
		t.Errorf("Update(%q): %v", collidingID, updateErr)
	}
}

func mustParseWhereID(t *testing.T, id string) *parse.Expr {
	t.Helper()
	return &parse.Expr{Kind: parse.KindCondition, Field: "id", Op: "=", Value: id}
}

// TestEngine_InsertBatch_ForcedShardCollision constructs a batch where two
// different ids are *guaranteed* to land on the same lockManager shard
// (rather than relying on the >99.9999% collision probability a normal
// 2000-doc batch already has), so this test doesn't depend on luck the
// way a randomly-generated-id batch would. This is what would have caught
// the self-deadlock bug this session found via
// TestEngine_LineDat_RealCrashRecovery timing out: insertBatchLocalDetailed
// locking a colliding shard twice in the same goroutine before this fix
// deduped by shard index instead of by id string.
func TestEngine_InsertBatch_ForcedShardCollision(t *testing.T) {
	e := newConcurrencyTestEngine(t)

	const dbName = "forced_shard_collision"
	const block = "block1"
	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock failed: %v", err)
	}

	lockKey := dbName + "\x00" + block
	target := e.docLockManager.ShardIndexFor(lockKey + "\x00id\x00seed")
	colliding := []string{"seed"}
	for i := 0; i < 200000 && len(colliding) < 4; i++ {
		id := fmt.Sprintf("cand-%d", i)
		if e.docLockManager.ShardIndexFor(lockKey+"\x00id\x00"+id) == target {
			colliding = append(colliding, id)
		}
	}
	if len(colliding) < 2 {
		t.Fatalf("couldn't find any colliding ids to test with -- lockManager sharding may have changed")
	}

	docs := make([]map[string]any, len(colliding))
	for i, id := range colliding {
		docs[i] = map[string]any{"id": id, "tag": "collision"}
	}

	done := make(chan struct{})
	var inserted int64
	go func() {
		inserted, _ = e.InsertBatch(dbName, block, docs)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("self-deadlock: InsertBatch with ids forced onto the same lock shard never returned")
	}

	if inserted != int64(len(colliding)) {
		t.Errorf("inserted = %d, want %d", inserted, len(colliding))
	}
	for _, id := range colliding {
		if _, ok := e.FindByID(dbName, block, id); !ok {
			t.Errorf("FindByID(%s): not found after batch insert", id)
		}
	}
}

// sorted-lock-acquisition change in insertBatchLocalDetailed: several
// goroutines each call InsertBatch with explicit, overlapping custom ids
// (so more than one docLockKey has to be locked per call, and different
// calls contend on the same ids in different orders). If the sorted
// acquisition order were wrong, this deadlocks instead of finishing --
// that's what the test timeout below is for.
func TestEngine_ConcurrentInsertBatch_OverlappingIDs(t *testing.T) {
	e := newConcurrencyTestEngine(t)

	const dbName = "concurrent_insert_batch_overlap"
	const block = "block1"
	if err := e.CreateDB(dbName); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.CreateBlock(dbName, block); err != nil {
		t.Fatalf("CreateBlock failed: %v", err)
	}

	const sharedIDs = 20
	const batches = 30

	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for b := 0; b < batches; b++ {
			wg.Add(1)
			go func(b int) {
				defer wg.Done()
				docs := make([]map[string]any, sharedIDs)
				for i := 0; i < sharedIDs; i++ {
					// Reverse order per-goroutine on purpose, so calls
					// disagree on insertion order -- only the sort
					// inside insertBatchLocalDetailed should keep this
					// deadlock-free.
					id := fmt.Sprintf("shared-%d", sharedIDs-1-i)
					docs[i] = map[string]any{"id": id, "batch": b}
				}
				inserted, _ := e.InsertBatch(dbName, block, docs)
				if inserted == 0 {
					t.Errorf("batch %d: 0 documents inserted", b)
				}
			}(b)
		}
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock: concurrent InsertBatch calls with overlapping ids never finished")
	}

	for i := 0; i < sharedIDs; i++ {
		id := fmt.Sprintf("shared-%d", i)
		if _, ok := e.FindByID(dbName, block, id); !ok {
			t.Errorf("FindByID(%s): not found", id)
		}
	}
}
