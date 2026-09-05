// Package storage holds CaimanDB's on-disk storage primitives: the
// per-database/per-block Badger handle pool, directory layout management,
// buffer pooling, external (large-document) blob storage, and payload
// compression. It has no dependency on the query/cluster/replication
// layers, which are the caller's responsibility.
package storage

import (
	"caimandb/internal/caimandb/logging"
	"encoding/json"
	"errors"
	"fmt"
	"go.uber.org/zap"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrMetaNotExist se devuelve por LoadDBMeta/LoadDBMetaBackup cuando el
// archivo de metadatos simplemente no existe todavía -- base recién
// creada, nunca se llamó Save. Es el único caso en el que los
// llamadores (ver hierarchy.go: Set/GetDBOwner) pueden seguir con un
// mapa vacío como si no hubiera metadatos: no se está descartando nada
// que existiera de verdad.
var ErrMetaNotExist = errors.New("metadata file does not exist")

// ErrMetaCorrupt se devuelve cuando el archivo de metadatos EXISTE pero
// no se pudo parsear como JSON válido -- bytes truncados por un crash a
// mitad de escritura, corrupción de disco, una edición manual rota,
// etc. A diferencia de ErrMetaNotExist, esto NUNCA debe tratarse como
// "sin metadatos": los bytes corruptos pueden seguir conteniendo, por
// ejemplo, el owner real de la base, simplemente ya no se pudieron leer
// -- pisarlos con un mapa vacío destruiría esa información para
// siempre en el siguiente Save. El archivo corrupto queda en
// cuarentena (renombrado a "<archivo>.corrupt-<timestamp>", nunca
// borrado) para que la investigación/recuperación manual siga siendo
// posible después.
var ErrMetaCorrupt = errors.New("metadata file is corrupt")

type DirectoryManager struct {
	dataRoot   string
	backupRoot string
	mu         sync.RWMutex
}

// NewDirectoryManager creates a manager whose backups directory
// defaults to a sibling of dataRoot (filepath.Dir(dataRoot)+"/backups"
// -- e.g. dataRoot "./data" gets backups at "./backups"), NOT nested
// inside dataRoot. Use NewDirectoryManagerWithBackupRoot to override
// that default explicitly.
func NewDirectoryManager(dataRoot string) *DirectoryManager {
	return NewDirectoryManagerWithBackupRoot(dataRoot, "")
}

// NewDirectoryManagerWithBackupRoot is NewDirectoryManager, but lets
// the caller pin an explicit backups directory (Config.BackupRoot)
// instead of accepting the sibling-of-dataRoot default. Passing ""
// for backupRoot falls back to that same default.
func NewDirectoryManagerWithBackupRoot(dataRoot, backupRoot string) *DirectoryManager {
	if backupRoot == "" {
		backupRoot = filepath.Join(filepath.Dir(filepath.Clean(dataRoot)), "backups")
	}
	return &DirectoryManager{
		dataRoot:   dataRoot,
		backupRoot: backupRoot,
	}
}

// DataRoot returns the root data directory this manager was created
// with -- databases and blocks live here. Backups deliberately do NOT:
// see BackupRoot()/BackupsPath() below.
func (dm *DirectoryManager) DataRoot() string {
	return dm.dataRoot
}

// BackupRoot returns the single top-level backups directory: a
// sibling of DataRoot (not nested inside it) unless
// NewDirectoryManagerWithBackupRoot pinned an explicit path. Both
// backup systems this project has -- EXPORT/legacy BACKUP (directly
// under this path, see BackupsPath()) and the encrypted-JSONL
// automatic backup store (under <BackupRoot>/arw/, see
// internal/caimandb/backup) -- share this one root, so there is
// exactly one backups directory on disk, not two.
func (dm *DirectoryManager) BackupRoot() string {
	return dm.backupRoot
}

func (dm *DirectoryManager) Init() error {
	if err := os.MkdirAll(dm.dataRoot, 0750); err != nil {
		return err
	}

	systemDirs := []string{
		filepath.Join(dm.dataRoot, "__users"),
		filepath.Join(dm.dataRoot, "__raft"),
		filepath.Join(dm.dataRoot, "__shards"),
		filepath.Join(dm.dataRoot, "__cluster"),
		filepath.Join(dm.dataRoot, "__system"),
		// The single backups directory (BackupRoot, a sibling of
		// dataRoot, not nested inside it) and its "arw" subdirectory
		// for the encrypted-JSONL automatic backup store -- see
		// BackupRoot's doc comment for why there's exactly one of
		// these, not the two ("<dataRoot>/backups" and
		// "<dataRoot>/backup/arw") this project used to create.
		dm.backupRoot,
		filepath.Join(dm.backupRoot, "arw"),
	}

	for _, dir := range systemDirs {
		if err := os.MkdirAll(dir, 0750); err != nil {
			return err
		}
	}

	return nil
}

func (dm *DirectoryManager) DBPath(name string) string {
	return filepath.Join(dm.dataRoot, name)
}

// BackupsPath returns the shared backups directory (BackupRoot) where
// EXPORT/legacy-BACKUP artifacts (.csv, .json, .bak, etc.) are stored,
// creating it on demand in case Init() ran before this directory
// existed. This is the same directory the encrypted-JSONL backup
// system's "arw" subdirectory lives under -- there is exactly one
// top-level backups directory, and it's a sibling of DataRoot, not
// nested inside it.
func (dm *DirectoryManager) BackupsPath() string {
	_ = os.MkdirAll(dm.backupRoot, 0750)
	return dm.backupRoot
}

func (dm *DirectoryManager) DBExists(name string) bool {
	_, err := os.Stat(dm.DBPath(name))
	return err == nil
}

func (dm *DirectoryManager) BlockPath(dbName, blockName string) string {
	return filepath.Join(dm.DBPath(dbName), blockName)
}

func (dm *DirectoryManager) BlockDataPath(dbName, blockName string) string {
	return filepath.Join(dm.BlockPath(dbName, blockName), "__data")
}

func (dm *DirectoryManager) BlockIndexPath(dbName, blockName string) string {
	return filepath.Join(dm.BlockPath(dbName, blockName), "__index")
}

func (dm *DirectoryManager) BlockMetaPath(dbName, blockName string) string {
	return filepath.Join(dm.BlockPath(dbName, blockName), "__meta")
}

func (dm *DirectoryManager) BlockExists(dbName, blockName string) bool {
	_, err := os.Stat(dm.BlockPath(dbName, blockName))
	return err == nil
}

func (dm *DirectoryManager) CreateBlockDirectories(dbName, blockName string) error {
	paths := []string{
		dm.BlockPath(dbName, blockName),
		dm.BlockDataPath(dbName, blockName),
		dm.BlockIndexPath(dbName, blockName),
		dm.BlockMetaPath(dbName, blockName),
	}

	for _, path := range paths {
		if err := os.MkdirAll(path, 0750); err != nil {
			return err
		}
	}

	return nil
}

func (dm *DirectoryManager) RemoveBlockDirectories(dbName, blockName string) error {
	return os.RemoveAll(dm.BlockPath(dbName, blockName))
}

func (dm *DirectoryManager) ListDatabases() ([]string, error) {
	entries, err := os.ReadDir(dm.dataRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var dbs []string
	for _, entry := range entries {
		if entry.IsDir() && !strings.HasPrefix(entry.Name(), "__") {
			dbs = append(dbs, entry.Name())
		}
	}
	sort.Strings(dbs)
	return dbs, nil
}

func (dm *DirectoryManager) ListBlocks(dbName string) ([]string, error) {
	dbPath := dm.DBPath(dbName)
	entries, err := os.ReadDir(dbPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var blocks []string
	for _, entry := range entries {
		if entry.IsDir() && !strings.HasPrefix(entry.Name(), "__") {
			blocks = append(blocks, entry.Name())
		}
	}
	sort.Strings(blocks)
	return blocks, nil
}

// writeFileAtomic escribe data en path pasando primero por un archivo
// temporal ("<path>.tmp") que se fsync-ea y luego se renombra sobre
// path. Eso es lo que hace la escritura atómica a ojos de cualquier
// lector concurrente: solo puede observar el archivo viejo completo o
// el nuevo completo, nunca uno a medias -- a diferencia de
// os.WriteFile, que trunca el archivo existente antes de escribir los
// bytes nuevos y así puede dejar a un lector concurrente (o a un
// crash a mitad de la escritura) viendo un archivo vacío o parcial.
// Usado por SaveBlockMeta y SaveDBMeta/db.json.bak.
func writeFileAtomic(path string, data []byte) error {
	tmpFile := path + ".tmp"

	f, err := os.OpenFile(tmpFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}

	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmpFile)
		return err
	}

	// Flush to the filesystem before the rename so the rename can't
	// expose a file whose contents haven't actually landed on disk.
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpFile)
		return err
	}

	if err := f.Close(); err != nil {
		os.Remove(tmpFile)
		return err
	}

	if err := os.Rename(tmpFile, path); err != nil {
		os.Remove(tmpFile)
		return err
	}

	return nil
}

// quarantineCorruptMeta se llama cuando un archivo de metadatos EXISTE
// pero no es JSON válido. En vez de dejarlo donde estaba (invitando a
// que un Save posterior lo pise y borre la única evidencia de qué
// pasó) o borrarlo directamente (perdiendo esa evidencia sin dejar
// rastro), lo renombra a "<archivo>.corrupt-<timestamp>" y deja
// constancia en el log. El renombrado es best-effort: si incluso eso
// falla (permisos, filesystem de solo lectura, etc.) se registra
// también, pero la llamada nunca "falla" por esto en el sentido de
// devolver error -- quien llama a loadJSONMetaFile ya recibe
// ErrMetaCorrupt de todas formas.
func quarantineCorruptMeta(path string, parseErr error) {
	dest := path + ".corrupt-" + time.Now().UTC().Format("20060102T150405.000000000Z")
	if err := os.Rename(path, dest); err != nil {
		logging.Log().Error("No se pudo poner en cuarentena un archivo de metadatos corrupto; queda en su lugar original y un Save posterior podría pisarlo",
			zap.String("path", path), zap.Error(parseErr), zap.NamedError("rename_error", err))
		return
	}
	logging.Log().Error("Metadatos corruptos detectados y puestos en cuarentena",
		zap.String("path", path), zap.String("quarantined_to", dest), zap.Error(parseErr))
}

// loadJSONMetaFile lee y parsea path como JSON, con la semántica de
// error compartida por LoadDBMeta/LoadDBMetaBackup: ErrMetaNotExist si
// el archivo simplemente no está ahí, ErrMetaCorrupt (envolviendo el
// error de json.Unmarshal, y tras poner el archivo en cuarentena) si
// está ahí pero no es JSON válido. Nunca devuelve (mapa vacío, nil)
// para un archivo corrupto -- ver el comentario de ErrMetaCorrupt.
func loadJSONMetaFile(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrMetaNotExist
		}
		return nil, err
	}

	var meta map[string]any
	if err := json.Unmarshal(data, &meta); err != nil {
		quarantineCorruptMeta(path, err)
		return nil, fmt.Errorf("%w: %s: %v", ErrMetaCorrupt, path, err)
	}

	return meta, nil
}

func (dm *DirectoryManager) SaveBlockMeta(dbName, blockName string, meta BlockMeta) error {
	metaPath := dm.BlockMetaPath(dbName, blockName)
	// Mirrors SaveDBMeta's MkdirAll: don't assume __meta already exists.
	// A block created before this directory was part of the layout, or
	// one whose __meta didn't survive some other edge case, would
	// otherwise fail every save with "no such file or directory" and
	// never be repairable by EnsureBlockMeta.
	if err := os.MkdirAll(metaPath, 0750); err != nil {
		return err
	}
	metaFile := filepath.Join(metaPath, "block.json")

	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}

	return writeFileAtomic(metaFile, data)
}

func (dm *DirectoryManager) LoadBlockMeta(dbName, blockName string) (BlockMeta, error) {
	metaFile := filepath.Join(dm.BlockMetaPath(dbName, blockName), "block.json")

	data, err := os.ReadFile(metaFile)
	if err != nil {
		return BlockMeta{}, err
	}

	var meta BlockMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return BlockMeta{}, err
	}

	return meta, nil
}

// EnsureBlockMeta returns blockName's metadata, transparently repairing
// it first if needed instead of surfacing an error for something this
// package can safely fix on its own. Two situations are repaired:
//
//  1. block.json is missing or unreadable (corrupt JSON, wiped by hand,
//     never written by a pre-metadata block, or -- the case that
//     originally motivated this -- a rename whose directory move
//     dropped or raced with __meta for any reason): a fresh record is
//     rebuilt from what's still on disk (directory mtime for
//     CreatedAt, actual on-disk size for SizeBytes) and persisted.
//  2. block.json loads fine but its Name/DB fields no longer match
//     blockName/dbName: this happens after RENAME BLOCK or RENAME
//     DATABASE, since the byte content of an already-existing
//     block.json isn't rewritten just by moving the directory it lives
//     in. The fields are corrected in place and re-saved.
//
// Only the block's directory has to actually exist; DocCount is best-
// effort in the rebuild case (0, since it isn't cheaply recoverable
// from disk alone) but every other field is accurate immediately, and
// DocCount self-corrects on the next insert/update/delete since those
// paths load-modify-save through this same method.
func (dm *DirectoryManager) EnsureBlockMeta(dbName, blockName string) (BlockMeta, error) {
	meta, err := dm.LoadBlockMeta(dbName, blockName)
	if err == nil {
		if meta.Name == blockName && meta.DB == dbName {
			return meta, nil
		}
		logging.Log().Info("Correcting stale block metadata after rename",
			zap.String("db", dbName), zap.String("block", blockName),
			zap.String("meta_db", meta.DB), zap.String("meta_name", meta.Name))
		meta.Name = blockName
		meta.DB = dbName
		meta.UpdatedAt = time.Now().Unix()
		if saveErr := dm.SaveBlockMeta(dbName, blockName, meta); saveErr != nil {
			logging.Log().Warn("Could not persist corrected block metadata",
				zap.String("db", dbName), zap.String("block", blockName), zap.Error(saveErr))
		}
		return meta, nil
	}

	if !dm.BlockExists(dbName, blockName) {
		return BlockMeta{}, err
	}

	logging.Log().Warn("Block metadata missing or unreadable, rebuilding it",
		zap.String("db", dbName), zap.String("block", blockName), zap.Error(err))

	created := time.Now().Unix()
	if info, statErr := os.Stat(dm.BlockPath(dbName, blockName)); statErr == nil {
		created = info.ModTime().Unix()
	}
	size, sizeErr := blockDirSize(dm.BlockDataPath(dbName, blockName))
	if sizeErr != nil {
		size = 0
	}

	rebuilt := BlockMeta{
		Name:      blockName,
		DB:        dbName,
		CreatedAt: created,
		UpdatedAt: time.Now().Unix(),
		DocCount:  0,
		SizeBytes: size,
	}
	if saveErr := dm.SaveBlockMeta(dbName, blockName, rebuilt); saveErr != nil {
		logging.Log().Warn("Could not persist rebuilt block metadata",
			zap.String("db", dbName), zap.String("block", blockName), zap.Error(saveErr))
	}
	return rebuilt, nil
}

// blockDirSize sums file sizes under path. Errors from individual
// entries are ignored (best-effort, used only to seed a rebuilt
// SizeBytes) rather than aborting the whole walk.
func blockDirSize(path string) (int64, error) {
	var size int64
	err := filepath.Walk(path, func(_ string, info os.FileInfo, walkErr error) error {
		if walkErr == nil && info != nil && !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	return size, err
}

// SaveDBMeta guarda meta como el db.json de dbName. Dos garantías que
// antes no existían:
//
//  1. Atómica: como SaveBlockMeta, escribe a un temporal y lo renombra
//     encima de db.json (writeFileAtomic) en vez de usar
//     os.WriteFile, que trunca el archivo existente antes de escribir
//     los bytes nuevos. Sin esto, un lector concurrente (LoadDBMeta,
//     típicamente desde GetDBOwner) o -- más grave -- un crash a
//     mitad de esta escritura podían dejar db.json truncado a cero
//     bytes o a JSON a medio escribir: exactamente la corrupción que
//     GetDBOwner/SetDBOwner (hierarchy.go) ya no pueden tratar como
//     "sin dueño".
//  2. db.json.bak: antes de pisar db.json, si el que ya está en disco
//     es legible y válido, se copia (también atómicamente) a
//     db.json.bak. Así siempre queda una copia "conocida buena"
//     anterior a esta escritura, que LoadDBMetaBackup puede usar para
//     recuperar el owner si una escritura futura deja db.json
//     corrupto. Si el db.json actual no existe (primer Save de esta
//     base) o ya está corrupto, .bak no se toca: no hay nada bueno
//     que respaldar, y pisar .bak con basura destruiría la única
//     copia buena que pudiera quedar de un ciclo anterior.
func (dm *DirectoryManager) SaveDBMeta(dbName string, meta map[string]any) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	metaPath := filepath.Join(dm.DBPath(dbName), "__meta")
	if err := os.MkdirAll(metaPath, 0750); err != nil {
		return err
	}

	metaFile := filepath.Join(metaPath, "db.json")
	backupFile := filepath.Join(metaPath, "db.json.bak")

	if current, err := os.ReadFile(metaFile); err == nil {
		var check map[string]any
		if json.Unmarshal(current, &check) == nil {
			if err := writeFileAtomic(backupFile, current); err != nil {
				logging.Log().Warn("No se pudo refrescar db.json.bak antes de guardar; se continúa sin respaldo actualizado",
					zap.String("db", dbName), zap.Error(err))
			}
		}
		// Si current existe pero ya está corrupto, no se toca .bak --
		// LoadDBMeta seguirá viendo (y poniendo en cuarentena) ese
		// db.json corrupto la próxima vez que alguien intente leerlo,
		// pero eso ocurre de forma independiente a este Save.
	}

	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}

	if err := writeFileAtomic(metaFile, data); err != nil {
		return err
	}

	// Garantía adicional y explícitamente opcional (ver meta_journal.go):
	// registrar este estado en el journal append-only, que a diferencia
	// de db.json.bak conserva TODO el historial, no solo la generación
	// anterior. Un fallo aquí se registra pero nunca hace fallar este
	// SaveDBMeta -- ya se completó la garantía primaria (escritura
	// atómica + .bak) antes de llegar a esta línea, y negarse a guardar
	// el owner de una base porque el journal tuvo un problema pasajero
	// sería peor que simplemente perder una línea de historial.
	if err := dm.appendMetaJournal(dbName, meta); err != nil {
		logging.Log().Warn("No se pudo añadir al journal de metadatos; el guardado principal (db.json) sí se completó",
			zap.String("db", dbName), zap.Error(err))
	}

	return nil
}

// LoadDBMeta carga el db.json de dbName. Ver ErrMetaNotExist /
// ErrMetaCorrupt: a diferencia de la versión anterior, un archivo
// corrupto ya NO se comporta igual que un archivo ausente -- se pone
// en cuarentena y se devuelve ErrMetaCorrupt explícitamente, para que
// llamadores como Set/GetDBOwner (hierarchy.go) nunca confundan "no
// pude leer esto, puede haber datos reales perdidos" con "no hay
// nada que leer, arranca de cero".
func (dm *DirectoryManager) LoadDBMeta(dbName string) (map[string]any, error) {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	metaFile := filepath.Join(dm.DBPath(dbName), "__meta", "db.json")
	return loadJSONMetaFile(metaFile)
}

// LoadDBMetaBackup carga db.json.bak (ver SaveDBMeta) de dbName, con la
// misma semántica de error que LoadDBMeta. Pensado para ser llamado
// explícitamente por un caller que ya sabe que db.json está
// corrupto (ErrMetaCorrupt) y quiere intentar una recuperación
// puntual -- nunca se llama automáticamente desde dentro de
// LoadDBMeta, precisamente para que ese "hubo que usar el respaldo"
// quede visible en vez de disolverse en un fallback silencioso.
func (dm *DirectoryManager) LoadDBMetaBackup(dbName string) (map[string]any, error) {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	backupFile := filepath.Join(dm.DBPath(dbName), "__meta", "db.json.bak")
	return loadJSONMetaFile(backupFile)
}

// BlockMeta is the small on-disk metadata record kept alongside each
// block (doc count, size, timestamps). It lives here (rather than with
// Document) because it's read/written exclusively through
// DirectoryManager's Save/LoadBlockMeta.
type BlockMeta struct {
	Name      string `json:"name"`
	DB        string `json:"db"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
	DocCount  int64  `json:"doc_count"`
	SizeBytes int64  `json:"size_bytes"`
}
