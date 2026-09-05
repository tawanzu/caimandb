package storage

// meta_journal.go añade, por encima del par db.json/db.json.bak
// (atómico, con cuarentena en corrupción -- ver directory.go), un
// tercer nivel de garantía explícitamente opcional: un journal
// append-only con el historial COMPLETO de cada estado que db.json
// tuvo, no solo el inmediatamente anterior.
//
// Por qué hace falta un tercer nivel si ya hay .bak: .bak solo
// recuerda UNA generación atrás. Si db.json se corrompe y, antes de
// que alguien lo note, ocurre un SaveDBMeta legítimo más (p.ej. un
// SetDBOwner corrigiendo manualmente el archivo, o cualquier otro
// cambio de metadata), .bak rota hacia ese nuevo estado y el que
// hubiera antes de la corrupción se pierde para siempre. El journal
// no rota: cada SaveDBMeta exitoso le añade una línea, así que
// siempre se puede reconstruir "cuál fue el último estado válido de
// db.json", sin importar cuántas generaciones atrás quedó.
//
// Formato: NDJSON (un objeto JSON por línea) en
// "<db>/__meta/db.json.journal", exactamente la misma convención que
// ya usa el WAL de documentos (wal/wal.go: ReadAll) para leer y
// detectar corrupción -- json.Decoder secuencial que se detiene en el
// primer error de decodificación en vez de intentar resincronizar,
// porque eso es indistinguible de la cola de una escritura cortada
// por un crash y no hay marcador de resync seguro en NDJSON. Ese
// mismo criterio se reutiliza aquí en vez de inventar uno nuevo.
import (
	"caimandb/internal/caimandb/logging"
	"encoding/json"
	"go.uber.org/zap"
	"io"
	"os"
	"path/filepath"
	"time"
)

// MetaJournalEntry es una línea del journal: una copia completa del
// mapa de metadatos que SaveDBMeta acaba de escribir con éxito, más
// cuándo. No es un diff -- guardar el estado completo (en vez de solo
// los cambios) es lo que permite que RepairDBMetaFromJournal
// reconstruya db.json leyendo una sola línea, sin tener que reproducir
// una cadena de diffs que podría, en sí misma, estar incompleta.
type MetaJournalEntry struct {
	Timestamp int64          `json:"ts"`
	DB        string         `json:"db"`
	Meta      map[string]any `json:"meta"`
}

func (dm *DirectoryManager) metaJournalPath(dbName string) string {
	return filepath.Join(dm.DBPath(dbName), "__meta", "db.json.journal")
}

// appendMetaJournal añade una entrada al journal de dbName. Se llama
// desde SaveDBMeta después de que el propio db.json ya se escribió
// atómicamente con éxito -- el journal es una garantía adicional, no
// la primaria, así que un fallo aquí se registra pero NUNCA hace
// fallar el SaveDBMeta que lo originó: perder una línea de historial
// es mucho menos grave que negarse a guardar el owner de una base
// porque el disco de journaling tuvo un problema pasajero.
//
// Se abre en modo append + se fsync-ea cada línea: a diferencia de
// writeFileAtomic (pensado para un archivo que se REEMPLAZA entero),
// un journal por diseño solo crece, así que la garantía que importa
// aquí es "lo que ya se anexó y fsync-eó nunca se pierde", no
// atomicidad de reemplazo -- un fsync por línea es lo que hace que un
// crash justo después de un SaveDBMeta exitoso no pueda dejar esa
// línea a medio escribir en el journal sin que ReadMetaJournal lo
// detecte como corte de cola (ver el comentario de ReadMetaJournal).
func (dm *DirectoryManager) appendMetaJournal(dbName string, meta map[string]any) error {
	path := dm.metaJournalPath(dbName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	entry := MetaJournalEntry{
		Timestamp: time.Now().Unix(),
		DB:        dbName,
		Meta:      meta,
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}

// ReadMetaJournal devuelve todas las entradas legibles del journal de
// dbName, en orden cronológico. Igual que wal.WAL.ReadAll: se detiene
// en la primera línea que no decodifica en vez de intentar
// resincronizar -- una línea corrupta en NDJSON solo puede ser, de
// forma segura de asumir, la cola de un append que un crash interrumpió
// a mitad de escribir (appendMetaJournal solo escribe líneas completas
// y las fsync-ea antes de devolver éxito, así que nunca hay un hueco
// corrupto *en medio* del archivo por su propia operación normal;
// medio archivo perdido por corrupción externa de disco es un caso
// distinto y más raro que este método no intenta diagnosticar).
// ErrMetaNotExist si el journal mismo nunca se creó (base sin ningún
// SaveDBMeta todavía, o creada antes de que este journal existiera).
func (dm *DirectoryManager) ReadMetaJournal(dbName string) ([]MetaJournalEntry, error) {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	path := dm.metaJournalPath(dbName)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrMetaNotExist
		}
		return nil, err
	}
	defer f.Close()

	var entries []MetaJournalEntry
	dec := json.NewDecoder(f)
	for {
		var entry MetaJournalEntry
		if err := dec.Decode(&entry); err == io.EOF {
			break
		} else if err != nil {
			logging.Log().Warn("Entrada de journal de metadatos corrupta o truncada; se detiene la reproducción en este punto",
				zap.String("db", dbName), zap.String("journal", path), zap.Error(err))
			break
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// LastGoodMetaFromJournal devuelve el Meta de la última entrada
// legible del journal de dbName -- el estado más reciente que
// SaveDBMeta confirmó haber escrito con éxito en algún momento,
// independientemente de en qué estado esté el db.json actual. Este es
// el nivel de recuperación que .bak (una sola generación) no puede
// ofrecer: si .bak también se perdió o quedó obsoleto por varias
// generaciones, esto sigue teniendo el historial completo.
func (dm *DirectoryManager) LastGoodMetaFromJournal(dbName string) (map[string]any, error) {
	entries, err := dm.ReadMetaJournal(dbName)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, ErrMetaNotExist
	}
	return entries[len(entries)-1].Meta, nil
}

// RepairDBMetaFromJournal reconstruye db.json de dbName a partir de la
// última entrada legible de su journal y la persiste vía SaveDBMeta
// (atómica, y que a su vez añade una nueva entrada al journal
// documentando la reparación). Pensado para uso explícito de un
// operador o de una ruta de recuperación automática (ver Engine en el
// paquete caimandb) tras confirmar que tanto db.json como db.json.bak
// están corruptos o ausentes -- no se llama automáticamente desde
// LoadDBMeta ni desde SaveDBMeta, por la misma razón que
// LoadDBMetaBackup tampoco se llama automáticamente: qué recuperación
// se usó debe quedar visible para quien llama, nunca disuelta en un
// fallback silencioso.
func (dm *DirectoryManager) RepairDBMetaFromJournal(dbName string) (map[string]any, error) {
	meta, err := dm.LastGoodMetaFromJournal(dbName)
	if err != nil {
		return nil, err
	}
	if err := dm.SaveDBMeta(dbName, meta); err != nil {
		return nil, err
	}
	logging.Log().Warn("db.json reconstruido desde db.json.journal",
		zap.String("db", dbName))
	return meta, nil
}
