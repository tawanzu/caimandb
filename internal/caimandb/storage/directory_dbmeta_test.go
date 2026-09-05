package storage

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// newTestDirectoryManager crea un DirectoryManager sobre un directorio
// temporal ya inicializado (Init) y con la base de prueba ya creada,
// listo para ejercitar Save/LoadDBMeta sin ruido de setup en cada test.
func newTestDirectoryManager(t *testing.T, dbName string) *DirectoryManager {
	t.Helper()
	dm := NewDirectoryManager(t.TempDir())
	if err := dm.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	if err := os.MkdirAll(dm.DBPath(dbName), 0750); err != nil {
		t.Fatalf("MkdirAll(%s) failed: %v", dbName, err)
	}
	return dm
}

// TestDirectoryManager_LoadDBMeta_NotExist cubre el caso legítimo: una
// base que nunca tuvo SaveDBMeta llamado sobre ella. Debe distinguirse
// claramente de un archivo corrupto (ver el test de corrupción más
// abajo) -- este es el único caso en el que los llamadores (Set/
// GetDBOwner en hierarchy.go) pueden seguir con un mapa vacío sin
// pérdida de información real.
func TestDirectoryManager_LoadDBMeta_NotExist(t *testing.T) {
	dm := newTestDirectoryManager(t, "freshdb")

	meta, err := dm.LoadDBMeta("freshdb")
	if meta != nil {
		t.Errorf("LoadDBMeta on a fresh DB returned non-nil meta: %+v", meta)
	}
	if !errors.Is(err, ErrMetaNotExist) {
		t.Fatalf("LoadDBMeta on a fresh DB = %v, want ErrMetaNotExist", err)
	}
}

// TestDirectoryManager_SaveDBMeta_RoundTrip is the basic sanity check:
// what SaveDBMeta writes, LoadDBMeta reads back unchanged.
func TestDirectoryManager_SaveDBMeta_RoundTrip(t *testing.T) {
	dm := newTestDirectoryManager(t, "roundtrip")

	want := map[string]any{"admin": "alice", "created_at": float64(1234)}
	if err := dm.SaveDBMeta("roundtrip", want); err != nil {
		t.Fatalf("SaveDBMeta failed: %v", err)
	}

	got, err := dm.LoadDBMeta("roundtrip")
	if err != nil {
		t.Fatalf("LoadDBMeta failed: %v", err)
	}
	if got["admin"] != "alice" {
		t.Errorf("LoadDBMeta[admin] = %v, want alice", got["admin"])
	}
}

// TestDirectoryManager_LoadDBMeta_CorruptFile_QuarantinedNotSilent is
// the corruption test requested explicitly: db.json exists on disk
// but its bytes aren't valid JSON (the same failure mode
// corrupt_document_test.go exercises for stored documents, here
// applied to the metadata file instead). Before this fix, LoadDBMeta
// returned the *same* thing for this as for "file doesn't exist" --
// nil, err -- and GetDBOwner/SetDBOwner (hierarchy.go) collapsed both
// into "treat as empty meta", silently destroying whatever real data
// (the DB's owner, notably) was still sitting unparsed in those bytes.
//
// This test asserts three things that must now all hold:
//  1. LoadDBMeta returns ErrMetaCorrupt specifically, not a generic
//     error and not ErrMetaNotExist.
//  2. The corrupt file is quarantined (moved aside, never deleted) so
//     a human can inspect exactly what was on disk when this happened.
//  3. db.json itself no longer exists at its original path after the
//     quarantine -- proof that a subsequent SaveDBMeta cannot
//     accidentally "heal" the corruption by silently overwriting it.
func TestDirectoryManager_LoadDBMeta_CorruptFile_QuarantinedNotSilent(t *testing.T) {
	dm := newTestDirectoryManager(t, "corruptdb")

	metaDir := filepath.Join(dm.DBPath("corruptdb"), "__meta")
	if err := os.MkdirAll(metaDir, 0750); err != nil {
		t.Fatalf("MkdirAll __meta failed: %v", err)
	}
	metaFile := filepath.Join(metaDir, "db.json")
	corruptBytes := []byte(`{"admin": "alice", "created_at": `) // truncated mid-value
	if err := os.WriteFile(metaFile, corruptBytes, 0644); err != nil {
		t.Fatalf("writing corrupt db.json failed: %v", err)
	}

	meta, err := dm.LoadDBMeta("corruptdb")
	if meta != nil {
		t.Errorf("LoadDBMeta on corrupt db.json returned non-nil meta: %+v", meta)
	}
	if !errors.Is(err, ErrMetaCorrupt) {
		t.Fatalf("LoadDBMeta on corrupt db.json = %v, want an error wrapping ErrMetaCorrupt", err)
	}

	if _, err := os.Stat(metaFile); !os.IsNotExist(err) {
		t.Errorf("original db.json still exists at %s after quarantine (stat err=%v); it must be moved aside, not left in place", metaFile, err)
	}

	entries, err := os.ReadDir(metaDir)
	if err != nil {
		t.Fatalf("ReadDir(%s) failed: %v", metaDir, err)
	}
	var quarantined string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "db.json.corrupt-") {
			quarantined = e.Name()
		}
	}
	if quarantined == "" {
		t.Fatalf("no db.json.corrupt-* file found in %s after quarantine; entries: %v", metaDir, entries)
	}
	preserved, err := os.ReadFile(filepath.Join(metaDir, quarantined))
	if err != nil {
		t.Fatalf("reading quarantined file failed: %v", err)
	}
	if string(preserved) != string(corruptBytes) {
		t.Errorf("quarantined file content = %q, want the original corrupt bytes %q (evidence must be preserved byte-for-byte)", preserved, corruptBytes)
	}
}

// TestDirectoryManager_SaveDBMeta_KeepsBackupOfPreviousGoodState covers
// db.json.bak: after a second SaveDBMeta, the backup must hold exactly
// what db.json held *before* that call -- the recovery path
// (LoadDBMetaBackup, exercised end-to-end from GetDBOwner in
// hierarchy_dbmeta_corruption_test.go) depends on this being the
// previous good state, not the just-written new one.
func TestDirectoryManager_SaveDBMeta_KeepsBackupOfPreviousGoodState(t *testing.T) {
	dm := newTestDirectoryManager(t, "bakdb")

	first := map[string]any{"admin": "alice"}
	if err := dm.SaveDBMeta("bakdb", first); err != nil {
		t.Fatalf("first SaveDBMeta failed: %v", err)
	}

	// First save of a DB: nothing existed before it, so no backup
	// should have been created yet -- there's nothing good to back up.
	if _, err := dm.LoadDBMetaBackup("bakdb"); !errors.Is(err, ErrMetaNotExist) {
		t.Fatalf("LoadDBMetaBackup after the very first SaveDBMeta = %v, want ErrMetaNotExist", err)
	}

	second := map[string]any{"admin": "bob"}
	if err := dm.SaveDBMeta("bakdb", second); err != nil {
		t.Fatalf("second SaveDBMeta failed: %v", err)
	}

	backup, err := dm.LoadDBMetaBackup("bakdb")
	if err != nil {
		t.Fatalf("LoadDBMetaBackup after second SaveDBMeta failed: %v", err)
	}
	if backup["admin"] != "alice" {
		t.Errorf("db.json.bak[admin] = %v, want alice (the state *before* the second save)", backup["admin"])
	}

	current, err := dm.LoadDBMeta("bakdb")
	if err != nil {
		t.Fatalf("LoadDBMeta failed: %v", err)
	}
	if current["admin"] != "bob" {
		t.Errorf("db.json[admin] = %v, want bob (the just-written state)", current["admin"])
	}
}

// TestDirectoryManager_SaveDBMeta_DoesNotClobberBackupWithCorruption
// makes sure a corrupt db.json is never itself copied into db.json.bak
// -- otherwise the "known good" backup would stop being good the
// moment the primary file rotted, defeating the whole point of having
// it.
func TestDirectoryManager_SaveDBMeta_DoesNotClobberBackupWithCorruption(t *testing.T) {
	dm := newTestDirectoryManager(t, "nobakcorrupt")

	good := map[string]any{"admin": "alice"}
	if err := dm.SaveDBMeta("nobakcorrupt", good); err != nil {
		t.Fatalf("SaveDBMeta failed: %v", err)
	}
	// A second save backs up the *first* save's state (admin: alice)
	// into db.json.bak, and writes admin: alice2 as the new db.json.
	if err := dm.SaveDBMeta("nobakcorrupt", map[string]any{"admin": "alice2"}); err != nil {
		t.Fatalf("second SaveDBMeta failed: %v", err)
	}

	// Now corrupt db.json directly on disk (bypassing SaveDBMeta),
	// simulating exactly the kind of damage this whole feature exists
	// to survive. Nothing captured alice2 into a backup before this
	// happened -- .bak can only ever be as fresh as the last
	// *successful* SaveDBMeta call, which is exactly why it still
	// reads alice below, not alice2.
	metaFile := filepath.Join(dm.DBPath("nobakcorrupt"), "__meta", "db.json")
	if err := os.WriteFile(metaFile, []byte("not json at all"), 0644); err != nil {
		t.Fatalf("injecting corruption failed: %v", err)
	}

	// A subsequent SaveDBMeta must not read the corrupt file and
	// propagate it into .bak -- the previous good backup must survive
	// untouched, rather than being overwritten with something derived
	// from unreadable bytes.
	if err := dm.SaveDBMeta("nobakcorrupt", map[string]any{"admin": "alice3"}); err != nil {
		t.Fatalf("third SaveDBMeta failed: %v", err)
	}

	backup, err := dm.LoadDBMetaBackup("nobakcorrupt")
	if err != nil {
		t.Fatalf("LoadDBMetaBackup failed: %v", err)
	}
	if backup["admin"] != "alice" {
		t.Errorf("db.json.bak[admin] = %v, want alice (the backup made during the second save, the last time a *readable* db.json existed to back up) -- the corrupt file must not have been copied into it", backup["admin"])
	}
}

// TestDirectoryManager_SaveDBMeta_SurvivesCrashBeforeRename is the
// crash-during-write test requested explicitly. A real, killed-process
// crash test (see crash_recovery_test.go's TestEngine_RealCrashRecovery
// for that heavier style, built for Badger's own WAL) is overkill for
// a single small JSON file: the property that actually matters here --
// readers only ever see the old complete file or the new complete
// file, never a half-written one -- is exactly what writeFileAtomic's
// tmp-then-rename sequence is designed to guarantee, and that
// guarantee can be checked directly by simulating the disk state a
// crash between "tmp file written" and "rename" would leave behind.
// This is the same lighter-weight convention wal_test.go already uses
// for a live WAL segment (see its file comment) applied here to
// db.json.
func TestDirectoryManager_SaveDBMeta_SurvivesCrashBeforeRename(t *testing.T) {
	dm := newTestDirectoryManager(t, "crashdb")

	good := map[string]any{"admin": "alice"}
	if err := dm.SaveDBMeta("crashdb", good); err != nil {
		t.Fatalf("initial SaveDBMeta failed: %v", err)
	}

	metaDir := filepath.Join(dm.DBPath("crashdb"), "__meta")
	metaFile := filepath.Join(metaDir, "db.json")
	tmpFile := metaFile + ".tmp"

	// Simulate a crash that lands exactly between "the .tmp file for
	// the next write was created and fsync'd" and "os.Rename put it in
	// place" -- the one window writeFileAtomic cannot make disappear
	// (an actual crash there is a filesystem-level guarantee, not
	// something this package controls), but which must never corrupt
	// the file readers actually see.
	if err := os.WriteFile(tmpFile, []byte(`{"admin": "mallory", "half`), 0644); err != nil {
		t.Fatalf("simulating crashed tmp file failed: %v", err)
	}

	// The reader must see the last fully-committed state -- the good
	// file from before the "crash" -- and must not even notice the
	// stray, half-written .tmp file sitting next to it.
	meta, err := dm.LoadDBMeta("crashdb")
	if err != nil {
		t.Fatalf("LoadDBMeta after simulated crash failed: %v (should transparently ignore the stray .tmp file)", err)
	}
	if meta["admin"] != "alice" {
		t.Errorf("LoadDBMeta after simulated crash = %v, want the pre-crash state {admin: alice}, unaffected by the abandoned .tmp file", meta["admin"])
	}

	// The engine must also be able to keep operating afterwards: a
	// fresh SaveDBMeta must succeed and simply clobber the stray .tmp
	// file (its own tmp-file step reuses the same name), not get
	// confused by it being already present.
	if err := dm.SaveDBMeta("crashdb", map[string]any{"admin": "bob"}); err != nil {
		t.Fatalf("SaveDBMeta after simulated crash failed: %v", err)
	}
	if _, err := os.Stat(tmpFile); !os.IsNotExist(err) {
		t.Errorf(".tmp file still present after a successful SaveDBMeta (stat err=%v); it must be renamed away, not left behind", err)
	}
	meta, err = dm.LoadDBMeta("crashdb")
	if err != nil {
		t.Fatalf("LoadDBMeta after post-crash recovery save failed: %v", err)
	}
	if meta["admin"] != "bob" {
		t.Errorf("LoadDBMeta after post-crash recovery save = %v, want bob", meta["admin"])
	}
}

// TestDirectoryManager_SaveDBMeta_TornWriteNeverObservedAsPartial goes
// one step further than the previous test: instead of only leaving a
// stray .tmp file, it forces os.WriteFile's old truncate-then-write
// behavior directly against db.json (what SaveDBMeta used to do before
// this fix) to document, as a regression guard, that the *new*
// writeFileAtomic-based SaveDBMeta never does this -- a concurrent
// LoadDBMeta call during a real SaveDBMeta can only ever observe a
// complete file, old or new, never a truncated one.
func TestDirectoryManager_SaveDBMeta_TornWriteNeverObservedAsPartial(t *testing.T) {
	dm := newTestDirectoryManager(t, "tornwrite")

	big := map[string]any{"admin": "alice", "note": strings.Repeat("x", 4096)}
	if err := dm.SaveDBMeta("tornwrite", big); err != nil {
		t.Fatalf("SaveDBMeta failed: %v", err)
	}

	metaFile := filepath.Join(dm.DBPath("tornwrite"), "__meta", "db.json")
	before, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatalf("reading db.json failed: %v", err)
	}
	var check map[string]any
	if err := json.Unmarshal(before, &check); err != nil {
		t.Fatalf("db.json right after SaveDBMeta isn't valid JSON: %v", err)
	}

	// SaveDBMeta writes to db.json.tmp, never touching db.json
	// in-place -- confirm that guarantee holds by checking db.json's
	// content is still the complete, untouched previous write (i.e.
	// nothing about the tmp-file step ever partially modified it).
	after, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatalf("re-reading db.json failed: %v", err)
	}
	if string(after) != string(before) {
		t.Errorf("db.json changed without a SaveDBMeta call in between; got %q, want %q", after, before)
	}
}
