package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// TestDirectoryManager_MetaJournal_NotExistUntilFirstSave mirrors
// LoadDBMeta's ErrMetaNotExist semantics: a DB that never had
// SaveDBMeta called on it has no journal either.
func TestDirectoryManager_MetaJournal_NotExistUntilFirstSave(t *testing.T) {
	dm := newTestDirectoryManager(t, "journalfresh")

	if _, err := dm.ReadMetaJournal("journalfresh"); !errors.Is(err, ErrMetaNotExist) {
		t.Fatalf("ReadMetaJournal on a fresh DB = %v, want ErrMetaNotExist", err)
	}
	if _, err := dm.LastGoodMetaFromJournal("journalfresh"); !errors.Is(err, ErrMetaNotExist) {
		t.Fatalf("LastGoodMetaFromJournal on a fresh DB = %v, want ErrMetaNotExist", err)
	}
}

// TestDirectoryManager_MetaJournal_AccumulatesEveryGeneration is the
// property that sets the journal apart from db.json.bak: .bak only
// ever remembers one generation back, but the journal keeps every
// state SaveDBMeta ever wrote, in order.
func TestDirectoryManager_MetaJournal_AccumulatesEveryGeneration(t *testing.T) {
	dm := newTestDirectoryManager(t, "journalgrow")

	for i := 0; i < 5; i++ {
		if err := dm.SaveDBMeta("journalgrow", map[string]any{"admin": "gen" + strconv.Itoa(i)}); err != nil {
			t.Fatalf("SaveDBMeta #%d failed: %v", i, err)
		}
	}

	entries, err := dm.ReadMetaJournal("journalgrow")
	if err != nil {
		t.Fatalf("ReadMetaJournal failed: %v", err)
	}
	if len(entries) != 5 {
		t.Fatalf("ReadMetaJournal returned %d entries, want 5 (one per SaveDBMeta call, unlike .bak which only keeps the last one)", len(entries))
	}
	for i, e := range entries {
		want := "gen" + strconv.Itoa(i)
		if e.Meta["admin"] != want {
			t.Errorf("entry %d admin = %v, want %s (journal entries must stay in write order)", i, e.Meta["admin"], want)
		}
	}

	last, err := dm.LastGoodMetaFromJournal("journalgrow")
	if err != nil {
		t.Fatalf("LastGoodMetaFromJournal failed: %v", err)
	}
	if last["admin"] != "gen4" {
		t.Errorf("LastGoodMetaFromJournal[admin] = %v, want gen4 (the most recent save)", last["admin"])
	}
}

// TestDirectoryManager_MetaJournal_TornTailEntryIsSkippedNotFatal
// checks the same "stop at the first corrupt/truncated entry, keep
// everything read so far" convention wal.WAL.ReadAll already uses for
// document WAL segments (see meta_journal.go's file comment): a crash
// right after a journal line was partially written must not make the
// whole journal (and therefore every earlier, complete entry) look
// unreadable.
func TestDirectoryManager_MetaJournal_TornTailEntryIsSkippedNotFatal(t *testing.T) {
	dm := newTestDirectoryManager(t, "journaltorn")

	if err := dm.SaveDBMeta("journaltorn", map[string]any{"admin": "alice"}); err != nil {
		t.Fatalf("SaveDBMeta failed: %v", err)
	}
	if err := dm.SaveDBMeta("journaltorn", map[string]any{"admin": "bob"}); err != nil {
		t.Fatalf("second SaveDBMeta failed: %v", err)
	}

	// Simulate a crash mid-append: a third line started but never
	// finished (no trailing newline, truncated JSON).
	journalPath := dm.metaJournalPath("journaltorn")
	f, err := os.OpenFile(journalPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("opening journal to simulate a torn append failed: %v", err)
	}
	if _, err := f.WriteString(`{"ts": 123, "db": "journaltorn", "meta": {"admin": "mal`); err != nil {
		t.Fatalf("writing simulated torn entry failed: %v", err)
	}
	f.Close()

	entries, err := dm.ReadMetaJournal("journaltorn")
	if err != nil {
		t.Fatalf("ReadMetaJournal after a torn tail entry failed outright: %v (it should instead return everything readable before the tear)", err)
	}
	if len(entries) != 2 {
		t.Fatalf("ReadMetaJournal after a torn tail entry returned %d entries, want 2 (alice, bob) -- the torn third entry should be silently dropped, not corrupt the whole read", len(entries))
	}
	if entries[0].Meta["admin"] != "alice" || entries[1].Meta["admin"] != "bob" {
		t.Errorf("entries after torn tail = %+v, want [alice, bob] unaffected", entries)
	}

	last, err := dm.LastGoodMetaFromJournal("journaltorn")
	if err != nil {
		t.Fatalf("LastGoodMetaFromJournal after a torn tail entry failed: %v", err)
	}
	if last["admin"] != "bob" {
		t.Errorf("LastGoodMetaFromJournal after a torn tail entry = %v, want bob (the last COMPLETE entry, not the torn 'mal' one)", last["admin"])
	}
}

// TestDirectoryManager_RepairDBMetaFromJournal_RestoresDBJSON is the
// explicit-recovery path: given a corrupted db.json (and no usable
// .bak), RepairDBMetaFromJournal must reconstruct a valid db.json from
// the journal's last good entry and leave the DB immediately usable
// again through the normal LoadDBMeta path.
func TestDirectoryManager_RepairDBMetaFromJournal_RestoresDBJSON(t *testing.T) {
	dm := newTestDirectoryManager(t, "journalrepair")

	if err := dm.SaveDBMeta("journalrepair", map[string]any{"admin": "alice"}); err != nil {
		t.Fatalf("SaveDBMeta failed: %v", err)
	}

	// Corrupt db.json directly, and also drop .bak (there isn't one
	// yet after a single save, but make the setup explicit and
	// future-proof against that assumption changing).
	metaFile := filepath.Join(dm.DBPath("journalrepair"), "__meta", "db.json")
	if err := os.WriteFile(metaFile, []byte("definitely not json"), 0644); err != nil {
		t.Fatalf("injecting corruption failed: %v", err)
	}

	restored, err := dm.RepairDBMetaFromJournal("journalrepair")
	if err != nil {
		t.Fatalf("RepairDBMetaFromJournal failed: %v", err)
	}
	if restored["admin"] != "alice" {
		t.Errorf("RepairDBMetaFromJournal returned %v, want admin=alice", restored)
	}

	// db.json must now be a normal, valid, directly-loadable file --
	// no more corruption, no more quarantine needed.
	meta, err := dm.LoadDBMeta("journalrepair")
	if err != nil {
		t.Fatalf("LoadDBMeta after RepairDBMetaFromJournal failed: %v (repair should leave db.json fully readable again)", err)
	}
	if meta["admin"] != "alice" {
		t.Errorf("LoadDBMeta after repair = %v, want admin=alice", meta)
	}
}

// TestDirectoryManager_RepairDBMetaFromJournal_NoJournalFails makes
// sure repair doesn't pretend to succeed when there's genuinely
// nothing to repair from.
func TestDirectoryManager_RepairDBMetaFromJournal_NoJournalFails(t *testing.T) {
	dm := newTestDirectoryManager(t, "journalrepairnone")

	if _, err := dm.RepairDBMetaFromJournal("journalrepairnone"); !errors.Is(err, ErrMetaNotExist) {
		t.Fatalf("RepairDBMetaFromJournal with no journal at all = %v, want ErrMetaNotExist", err)
	}
}
