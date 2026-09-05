package caimandb

// This file covers the actual risk that motivated SaveDBMeta/LoadDBMeta
// becoming atomic and quarantine-on-corrupt (storage/directory.go) and
// SetDBOwner/GetDBOwner losing their silent fallbacks (hierarchy.go):
// a corrupted db.json must never be silently read as "no owner",
// because that's exactly the kind of confusion that breaks tenant
// isolation (see hierarchy_isolation_test.go for the isolation rules
// GetDBOwner ultimately backs).

import (
	"caimandb/internal/caimandb/storage"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// corruptDBMetaFile overwrites dbName's db.json on disk with bytes
// that aren't valid JSON, simulating exactly the kind of damage a
// crash mid-write, a bad disk sector, or a broken manual edit would
// leave behind -- the same failure mode
// corrupt_document_test.go exercises for stored documents, applied
// here to a database's metadata file.
func corruptDBMetaFile(t *testing.T, e *Engine, dbName string) {
	t.Helper()
	metaFile := filepath.Join(e.dirMgr.DBPath(dbName), "__meta", "db.json")
	if err := os.WriteFile(metaFile, []byte("{not valid json"), 0644); err != nil {
		t.Fatalf("corrupting db.json for %s failed: %v", dbName, err)
	}
}

// TestEngine_GetDBOwner_NotExist_NoOwnerNoError is the baseline: a
// database created without an OWNER clause legitimately has no owner
// recorded yet. This must stay ("", nil), never an error -- there's
// nothing wrong here.
func TestEngine_GetDBOwner_NotExist_NoOwnerNoError(t *testing.T) {
	e := newConcurrencyTestEngine(t)
	if err := e.CreateDB("ownerless"); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}

	owner, err := e.GetDBOwner("ownerless")
	if err != nil {
		t.Fatalf("GetDBOwner on a DB with no OWNER clause returned an error: %v", err)
	}
	if owner != "" {
		t.Errorf("GetDBOwner on a DB with no OWNER clause = %q, want \"\"", owner)
	}
}

// TestEngine_SetDBOwner_GetDBOwner_RoundTrip is the basic sanity check
// for the happy path, unaffected by any of this file's corruption
// scenarios.
func TestEngine_SetDBOwner_GetDBOwner_RoundTrip(t *testing.T) {
	e := newConcurrencyTestEngine(t)
	if err := e.CreateDB("tenant_ok"); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.SetDBOwner("tenant_ok", "alice"); err != nil {
		t.Fatalf("SetDBOwner failed: %v", err)
	}

	owner, err := e.GetDBOwner("tenant_ok")
	if err != nil {
		t.Fatalf("GetDBOwner failed: %v", err)
	}
	if owner != "alice" {
		t.Errorf("GetDBOwner = %q, want alice", owner)
	}
}

// TestEngine_GetDBOwner_CorruptMeta_RecoversFromJournalWithNoBackup is
// the core regression test, one level deeper than db.json.bak: before
// this fix, a corrupted db.json made GetDBOwner return "" exactly as
// if the DB had never had an owner assigned -- indistinguishable from
// the legitimate case in TestEngine_GetDBOwner_NotExist_NoOwnerNoError
// above. Any isolation check built on that ("" means "no owner", "no
// owner" might mean "anyone can claim it" depending on the caller)
// would then be reasoning about fabricated data.
//
// Here db.json is corrupted *without* a db.json.bak ever having
// existed: CreateDB calls SaveDBMeta exactly once (the DB's initial
// metadata -- name/created_at/version, no owner yet), and a save's
// very first call never touches .bak (see
// storage.DirectoryManager.SaveDBMeta: there's nothing prior to back
// up). But that same first SaveDBMeta call also appends to
// db.json.journal (meta_journal.go) -- so even with .bak unusable,
// GetDBOwner still has a real, non-fabricated answer to recover from,
// and must say so explicitly via ErrDBMetaRecovered rather than
// silently returning ("", nil).
func TestEngine_GetDBOwner_CorruptMeta_RecoversFromJournalWithNoBackup(t *testing.T) {
	e := newConcurrencyTestEngine(t)
	if err := e.CreateDB("tenant_corrupt"); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}

	// Confirm the precondition this test depends on: no db.json.bak
	// exists yet (only one SaveDBMeta has ever run), so any recovery
	// GetDBOwner performs below can only come from the journal.
	if _, err := e.dirMgr.LoadDBMetaBackup("tenant_corrupt"); !errors.Is(err, storage.ErrMetaNotExist) {
		t.Fatalf("precondition failed: LoadDBMetaBackup = %v, want ErrMetaNotExist (test assumes no .bak exists yet)", err)
	}

	corruptDBMetaFile(t, e, "tenant_corrupt")

	owner, err := e.GetDBOwner("tenant_corrupt")
	if err == nil {
		t.Fatalf("GetDBOwner on a DB with corrupted db.json returned a nil error (owner=%q) -- corruption must never look like success, even when recovery from the journal succeeds", owner)
	}
	if !errors.Is(err, ErrDBMetaRecovered) {
		t.Errorf("GetDBOwner error = %v, want it to wrap ErrDBMetaRecovered", err)
	}
	// CreateDB never set an owner, so the journal's one entry correctly
	// has admin=="" -- this is the real prior state, not a fabricated
	// empty owner: the distinction from
	// TestEngine_GetDBOwner_NotExist_NoOwnerNoError is that this path
	// came with a loud error, not a quiet ("", nil).
	if owner != "" {
		t.Errorf("GetDBOwner recovered owner = %q, want \"\" (CreateDB never assigned one)", owner)
	}
}

// TestEngine_GetDBOwner_AllRecoverySourcesExhausted_FailsClosed is the
// true worst case: db.json corrupted, no db.json.bak, AND the journal
// itself missing too (simulating, e.g., an operator or an external
// cleanup tool having removed it, or a filesystem that lost it
// independently of db.json). With every recovery source exhausted,
// GetDBOwner must still never fabricate an owner -- it returns
// ("", err) with err carrying the original corruption, not
// ErrDBMetaRecovered (nothing was actually recovered).
func TestEngine_GetDBOwner_AllRecoverySourcesExhausted_FailsClosed(t *testing.T) {
	e := newConcurrencyTestEngine(t)
	if err := e.CreateDB("tenant_unrecoverable"); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}

	corruptDBMetaFile(t, e, "tenant_unrecoverable")

	journalPath := filepath.Join(e.dirMgr.DBPath("tenant_unrecoverable"), "__meta", "db.json.journal")
	if err := os.Remove(journalPath); err != nil {
		t.Fatalf("removing the journal for this test's setup failed: %v", err)
	}

	owner, err := e.GetDBOwner("tenant_unrecoverable")
	if err == nil {
		t.Fatalf("GetDBOwner with every recovery source exhausted returned a nil error (owner=%q) -- must fail closed, not look like success", owner)
	}
	if owner != "" {
		t.Errorf("GetDBOwner with every recovery source exhausted = %q, want \"\" alongside the error", owner)
	}
	if errors.Is(err, ErrDBMetaRecovered) {
		t.Errorf("GetDBOwner error = %v, wrongly claims a recovery happened -- nothing was recoverable", err)
	}
	if !errors.Is(err, storage.ErrMetaCorrupt) {
		t.Errorf("GetDBOwner error = %v, want it to wrap storage.ErrMetaCorrupt", err)
	}
}

// TestEngine_GetDBOwner_RecoversFromBackupAfterCorruption exercises
// the db.json.bak recovery path end-to-end: with a prior good state on
// disk (created by a second SaveDBMeta -- see
// storage.DirectoryManager.SaveDBMeta's backup-rotation comment),
// corrupting the *current* db.json must not lose the owner: GetDBOwner
// recovers it from the backup, but still signals -- via a non-nil
// error wrapping ErrDBMetaRecovered -- that db.json itself needs
// attention, instead of returning (owner, nil) as if nothing had
// happened.
func TestEngine_GetDBOwner_RecoversFromBackupAfterCorruption(t *testing.T) {
	e := newConcurrencyTestEngine(t)
	if err := e.CreateDB("tenant_recoverable"); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	// First SetDBOwner: db.json = {..., admin: alice}, no .bak yet.
	if err := e.SetDBOwner("tenant_recoverable", "alice"); err != nil {
		t.Fatalf("first SetDBOwner failed: %v", err)
	}
	// Second SetDBOwner: db.json = {..., admin: alice2}, and now
	// db.json.bak holds the previous state (admin: alice).
	if err := e.SetDBOwner("tenant_recoverable", "alice2"); err != nil {
		t.Fatalf("second SetDBOwner failed: %v", err)
	}

	corruptDBMetaFile(t, e, "tenant_recoverable")

	owner, err := e.GetDBOwner("tenant_recoverable")
	if err == nil {
		t.Fatalf("GetDBOwner after corrupting db.json (with a usable .bak) returned a nil error -- recovering from a backup must still be flagged, not treated as a clean read")
	}
	if !errors.Is(err, ErrDBMetaRecovered) {
		t.Errorf("GetDBOwner error = %v, want it to wrap ErrDBMetaRecovered", err)
	}
	// The recovered owner is the backup's -- alice, the state from
	// *before* the corrupted write -- not alice2 and not "".
	if owner != "alice" {
		t.Errorf("GetDBOwner recovered owner = %q, want alice (the last good state in db.json.bak)", owner)
	}
}

// TestEngine_SetDBOwner_RefusesToOverwriteCorruptMeta is the
// SetDBOwner-side half of the same fix: before it, SetDBOwner treated
// any LoadDBMeta failure -- corrupt or missing, no distinction -- as
// "start from an empty map", meaning a call to SetDBOwner on a DB with
// a corrupted db.json would happily write a brand new, valid file
// containing only the "admin" key, permanently destroying whatever
// else survived in the corrupted bytes (and masking the corruption
// entirely, since the next read would succeed). Now it must refuse and
// return an error instead, leaving the quarantined file exactly as
// LoadDBMeta left it for later investigation.
func TestEngine_SetDBOwner_RefusesToOverwriteCorruptMeta(t *testing.T) {
	e := newConcurrencyTestEngine(t)
	if err := e.CreateDB("tenant_locked"); err != nil {
		t.Fatalf("CreateDB failed: %v", err)
	}
	if err := e.SetDBOwner("tenant_locked", "alice"); err != nil {
		t.Fatalf("initial SetDBOwner failed: %v", err)
	}

	corruptDBMetaFile(t, e, "tenant_locked")

	if err := e.SetDBOwner("tenant_locked", "mallory"); err == nil {
		t.Fatalf("SetDBOwner succeeded on a DB with corrupted db.json -- it must refuse instead of silently overwriting unread data with a fresh, owner-only file")
	}

	// Confirm the DB really is left in the "needs investigation" state
	// rather than quietly repaired: db.json must not exist at its
	// original path (LoadDBMeta's quarantine already moved it aside),
	// and no new, "clean" db.json should have been written in its
	// place by the refused SetDBOwner call.
	metaFile := filepath.Join(e.dirMgr.DBPath("tenant_locked"), "__meta", "db.json")
	data, statErr := os.ReadFile(metaFile)
	if statErr == nil {
		t.Errorf("db.json exists again after the refused SetDBOwner (content=%q) -- it must have stayed quarantined, not been replaced", data)
	}
}
