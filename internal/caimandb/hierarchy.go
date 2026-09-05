// hierarchy.go implementa la administración jerárquica y aislada de
// CaimanDB descrita en docs/hierarchy.md:
//
//	ADMIN_GENERAL
//	│
//	├── BASE A → ADMIN A ── SUBADMIN / DEV / USUARIOS
//	└── BASE B → ADMIN B ── SUBADMIN / DEV / USUARIOS
//
// Regla: Identidad → Rol → Base/Scope → Permisos → Acceso.
//
// Este archivo reúne los puntos que antes no existían en absoluto en el
// motor: quién puede crear qué rol y en qué base (authorizeCreateUser),
// quién es el dueño (owner) de cada base (Set/GetDBOwner, guardado en los
// metadatos de la base -- ver storage.DirectoryManager.Save/LoadDBMeta),
// y si una sesión autenticada puede operar sobre una base dada
// (UserCanAccessDB / enforceSessionIsolation).
package caimandb

import (
	"caimandb/internal/caimandb/storage"
	"errors"
	"fmt"
	"go.uber.org/zap"
	"strings"
)

// dbMetaOwnerKey es la clave dentro de los metadatos de la base
// (db.json, ver storage.DirectoryManager.SaveDBMeta) donde se guarda el
// username del ADMIN dueño de esa base.
const dbMetaOwnerKey = "admin"

// ErrDBMetaRecovered envuelve el error devuelto por GetDBOwner cuando
// db.json estaba corrupto pero el owner pudo recuperarse de una fuente
// de respaldo -- db.json.bak o, si ese tampoco estaba disponible, el
// journal append-only (ver storage.DirectoryManager.SaveDBMeta /
// LoadDBMetaBackup / LastGoodMetaFromJournal en meta_journal.go). El
// mensaje de log que acompaña a cada caso (ver GetDBOwner) sí distingue
// cuál de las dos fuentes se usó; este error solo señala, de forma
// uniforme, "se recuperó, no se devolvió un owner fabricado, pero
// db.json en sí necesita atención" -- fue puesto en cuarentena, ver
// storage.ErrMetaCorrupt.
var ErrDBMetaRecovered = errors.New("db metadata recovered from a backup source after corruption")

// UserCanAccessDB reporta si u puede operar sobre la base db. El Admin
// General accede a cualquier base; el resto solo a la suya propia
// (u.Database). Esta es la regla de aislamiento central: ningún admin
// puede acceder a otra base salvo el Admin General.
func UserCanAccessDB(u User, db string) bool {
	if IsGeneralAdmin(u.Role) {
		return true
	}
	return db != "" && u.Database != "" && u.Database == db
}

// SetDBOwner registra en los metadatos de db qué ADMIN la administra,
// preservando cualquier otro metadato ya guardado (SaveDBMeta reemplaza
// el archivo completo, así que primero se relee lo existente).
//
// Antes, si LoadDBMeta fallaba por CUALQUIER motivo -- "no existe
// todavía" y "existe pero está corrupto" se trataban exactamente
// igual -- se descartaba en silencio lo que hubiera y se guardaba un
// mapa nuevo desde cero. Eso es justo el escenario que rompe el
// aislamiento entre tenants: un db.json corrupto por una escritura
// interrumpida a mitad de camino (crash, disco lleno, lo que sea)
// terminaba, en el siguiente SetDBOwner, reemplazado por un archivo
// *válido* que solo tiene la clave "admin" -- borrando para siempre
// cualquier otro metadato que hubiera sobrevivido en esos bytes
// corruptos, sin que nadie se entere ni pueda investigarlo después.
//
// Ahora se distingue:
//   - storage.ErrMetaNotExist (base recién creada, primer Save):
//     sigue siendo el único caso que arranca de un mapa vacío -- es
//     legítimo, no hay nada que destruir.
//   - cualquier otro error, en particular storage.ErrMetaCorrupt: la
//     operación se aborta con error en vez de pisar lo que no se pudo
//     leer y verificar primero. db.json ya quedó en cuarentena por
//     LoadDBMeta (ver storage.ErrMetaCorrupt) para que se pueda
//     investigar; SetDBOwner simplemente se niega a escribir encima
//     de una situación que no entiende.
func (e *Engine) SetDBOwner(db, adminUsername string) error {
	meta, err := e.dirMgr.LoadDBMeta(db)
	if err != nil {
		if !errors.Is(err, storage.ErrMetaNotExist) {
			log().Error("No se pudo establecer el owner: metadatos existentes ilegibles, no se van a sobrescribir a ciegas",
				zap.String("db", db), zap.String("owner", adminUsername), zap.Error(err))
			return fmt.Errorf("no se puede establecer el owner de %q: metadatos existentes ilegibles (%w); revise el archivo en cuarentena antes de reintentar", db, err)
		}
		meta = map[string]any{}
	}
	meta[dbMetaOwnerKey] = adminUsername
	return e.dirMgr.SaveDBMeta(db, meta)
}

// GetDBOwner devuelve el username del ADMIN dueño de db.
//
// Antes devolvía "" tanto si la base no tenía dueño asignado como si
// sus metadatos simplemente no se pudieron leer -- dos situaciones muy
// distintas que confundirlas es justo el riesgo: un db.json corrupto
// (bytes truncados por un crash a mitad de escritura, por ejemplo)
// hacía que GetDBOwner devolviera "" en silencio, indistinguible de
// una base legítimamente sin dueño. Cualquier decisión de acceso
// tomada sobre ese "" (UserCanAccessDB, por ejemplo) estaría entonces
// razonando sobre un dato inventado, no sobre el dueño real -- podría
// abrir la base a cualquiera, o bloquear al dueño legítimo.
//
// Ahora:
//   - db.json no existe (storage.ErrMetaNotExist; base legítimamente
//     sin OWNER, p.ej. creada por el Admin General sin esa cláusula):
//     devuelve ("", nil).
//   - db.json existe y es válido: devuelve (owner, nil); owner=="" si
//     la clave simplemente no está establecida.
//   - db.json existe pero está corrupto (storage.ErrMetaCorrupt): NUNCA
//     se devuelve ("", nil) como si no hubiera dueño. Se intenta
//     recuperar desde db.json.bak (ver SaveDBMeta); si funciona, se
//     devuelve el owner del respaldo junto con un error que envuelve
//     ErrDBMetaRecovered, para que el llamador sepa que el dato es de
//     fiar pero que db.json necesita atención. Si ni el respaldo puede
//     leerse, se devuelve ("", err) -- nunca ("", nil) -- para que el
//     llamador pueda decidir fail-closed (denegar acceso) en vez de
//     fail-open sobre un owner desconocido.
func (e *Engine) GetDBOwner(db string) (string, error) {
	meta, err := e.dirMgr.LoadDBMeta(db)
	if err == nil {
		owner, _ := meta[dbMetaOwnerKey].(string)
		return owner, nil
	}
	if errors.Is(err, storage.ErrMetaNotExist) {
		return "", nil
	}

	log().Error("db.json ilegible al buscar el dueño de la base; no se asume 'sin dueño'",
		zap.String("db", db), zap.Error(err))

	if backup, backErr := e.dirMgr.LoadDBMetaBackup(db); backErr == nil {
		owner, _ := backup[dbMetaOwnerKey].(string)
		log().Warn("Dueño de la base recuperado desde db.json.bak tras corrupción de db.json",
			zap.String("db", db), zap.String("owner", owner))
		return owner, fmt.Errorf("%w: %v", ErrDBMetaRecovered, err)
	}

	// db.json.bak también falló (no existe, o está corrupto a su vez --
	// solo guarda una generación, así que puede llevar tiempo sin
	// refrescarse si nadie ha vuelto a llamar SaveDBMeta desde la
	// corrupción). Último recurso: el journal append-only
	// (meta_journal.go), que a diferencia de .bak conserva todo el
	// historial, no solo la generación inmediatamente anterior.
	if fromJournal, jErr := e.dirMgr.LastGoodMetaFromJournal(db); jErr == nil {
		owner, _ := fromJournal[dbMetaOwnerKey].(string)
		log().Warn("Dueño de la base recuperado desde db.json.journal tras corrupción de db.json y db.json.bak",
			zap.String("db", db), zap.String("owner", owner))
		return owner, fmt.Errorf("%w: %v", ErrDBMetaRecovered, err)
	}

	return "", err
}

// RepairDBMeta reconstruye el db.json de db a partir de la última
// entrada legible de su journal de metadatos (ver
// storage.DirectoryManager.RepairDBMetaFromJournal) y lo persiste de
// nuevo mediante un SaveDBMeta normal -- lo que también refresca
// db.json.bak y añade una nueva entrada al journal documentando la
// reparación.
//
// A diferencia de la recuperación automática dentro de GetDBOwner
// (que solo lee desde el respaldo/journal sin tocar el db.json
// corrupto en disco, precisamente para no ocultar que algo anda mal),
// RepairDBMeta es una acción explícita: pensada para que un operador
// la invoque a propósito después de confirmar, vía los logs de
// cuarentena (ver storage.ErrMetaCorrupt), que db.json necesita
// arreglo. Nunca se llama automáticamente desde ningún punto de
// lectura del motor.
func (e *Engine) RepairDBMeta(db string) (map[string]any, error) {
	return e.dirMgr.RepairDBMetaFromJournal(db)
}

// authorizeCreateUser aplica la regla "Identidad → Rol → Base/Scope →
// Permisos → Acceso" al comando CREATE USER. sess es la sesión que
// ejecuta el comando; si sess.authRole está vacío se trata de la
// consola local (operador ya confiado con la máquina/proceso: arranque,
// mantenimiento), que conserva el comportamiento histórico sin
// restricciones adicionales -- las mismas reglas de CreateUserWithOpts
// (rol válido, DATABASE obligatorio salvo ADMIN_GENERAL) siguen
// aplicando de todas formas. eng puede ser nil (algunos tests/rutas de
// consola no necesitan chequear grants); si lo es, la rama del grant
// "manage_users" de abajo simplemente deniega en vez de comportarse
// como si el grant existiera -- fail closed, nunca fail open.
//
// Completa opts.Database con la base de la sesión cuando el llamador no
// la indicó explícitamente, así "CREATE USER x ... ROLE DEVELOPER" (sin
// DATABASE) hereda la base del ADMIN/SUBADMIN que lo ejecuta.
func authorizeCreateUser(eng *Engine, sess *Session, opts *CreateUserOpts) error {
	if sess == nil || sess.authRole == "" {
		return nil
	}

	targetRole, ok := normalizeRole(opts.Role)
	if !ok {
		return fmt.Errorf("invalid role: %s", opts.Role)
	}

	// Se normaliza una sola vez aquí: sess.authRole llega ya canónico
	// (mayúsculas) desde el login real (AuthUserDetailed / JWT), pero
	// comparar en crudo sigue siendo frágil -- ver requireDBAccess más
	// abajo para la misma razón. IsGeneralAdmin ya normaliza por su
	// cuenta; el resto de este switch debe hacerlo también para no
	// denegar (o, peor, conceder) por una diferencia de mayúsculas.
	callerRole := strings.ToUpper(sess.authRole)

	switch {
	case IsGeneralAdmin(sess.authRole):
		// El Admin General crea cualquier rol en cualquier base.
		return nil

	case callerRole == RoleAdmin || callerRole == RoleSubadmin:
		// Un ADMIN/SUBADMIN administra únicamente su propia base y solo
		// puede dar de alta SUBADMIN, DEVELOPER o USER -- nunca otro
		// ADMIN ni un ADMIN_GENERAL (eso rompería el aislamiento).
		if targetRole == RoleGeneralAdmin || targetRole == RoleAdmin {
			return fmt.Errorf("solo %s puede crear usuarios con rol %s", RoleGeneralAdmin, targetRole)
		}
		if sess.authDatabase == "" {
			return fmt.Errorf("la sesión no tiene una base asignada")
		}
		if opts.Database == "" {
			opts.Database = sess.authDatabase
		}
		if opts.Database != sess.authDatabase {
			return fmt.Errorf("no puede crear usuarios fuera de su propia base (%s)", sess.authDatabase)
		}
		return nil

	default:
		// Nuevo: un rol sin privilegio de administrador (DEVELOPER,
		// USER) puede crear cuentas DEVELOPER/USER en su propia base si
		// tiene el grant "manage_users" ahí -- ver acl.go. Deliberadamente
		// más angosto que lo que ya puede un SUBADMIN: este camino
		// jamás permite crear SUBADMIN/ADMIN/ADMIN_GENERAL, sin importar
		// qué grant tenga la sesión -- eso sigue reservado al rol fijo
		// del caso de arriba. Mismo principio aditivo del resto del
		// sistema de grants (acl.go): esto solo puede AMPLIAR lo que el
		// rol ya permite, nunca reemplaza ni relaja la regla de "nunca
		// un par o superior" que ya aplica arriba.
		if targetRole == RoleGeneralAdmin || targetRole == RoleAdmin || targetRole == RoleSubadmin {
			return fmt.Errorf("el rol %s no tiene permiso para crear usuarios con rol %s", sess.authRole, targetRole)
		}
		if eng == nil || sess.authDatabase == "" || !eng.hasGrantedAccess(sess.authUser, sess.authDatabase, "*", "manage_users") {
			return fmt.Errorf("el rol %s no tiene permiso para crear usuarios", sess.authRole)
		}
		if opts.Database == "" {
			opts.Database = sess.authDatabase
		}
		if opts.Database != sess.authDatabase {
			return fmt.Errorf("no puede crear usuarios fuera de su base con permiso otorgado (%s)", sess.authDatabase)
		}
		return nil
	}
}

// enforceSessionIsolation es el punto central de aislamiento: se llama
// al inicio de parseAndExec para toda sesión autenticada (sess.authRole
// != "", típicamente peticiones HTTP) que no sea Admin General. Impide
// que la sesión opere con sess.currentDB apuntando a una base ajena, sin
// importar cómo haya llegado a valer eso (USE/CD dentro de la sesión, o
// -- el camino más común -- el parámetro ?db= / "db" del endpoint HTTP,
// que fija currentDB directamente sin pasar por USE).
//
// Nota de alcance: esto cierra el acceso vía sess.currentDB. Comandos
// que reciben el nombre de la base como argumento explícito en vez de
// usar currentDB (p.ej. ANALYZE DB <otra>, BACKUP <otra> ...) no quedan
// cubiertos todavía por este gate central -- ver docs/hierarchy.md,
// sección "Alcance actual", para el plan de cerrarlo caso por caso.
func enforceSessionIsolation(eng *Engine, sess *Session) error {
	if sess == nil || sess.authRole == "" || IsGeneralAdmin(sess.authRole) {
		return nil
	}
	if sess.currentDB == "" {
		return nil
	}
	if sess.authDatabase == "" {
		return fmt.Errorf("la sesión no tiene una base asignada")
	}
	if sess.currentDB != sess.authDatabase {
		// A granular GRANT (acl.go) to a specific block in currentDB is
		// enough to keep operating there, even though the role alone
		// only covers authDatabase -- this is the same exception the
		// USE/CD gate in dsl_parser.go already makes, applied here too
		// since this is the central per-command re-check (see the
		// scope note above: currentDB can be set other ways besides
		// USE, e.g. the HTTP endpoint's ?db= param).
		if eng != nil && eng.hasAnyGrantInDB(sess.authUser, sess.currentDB) {
			return nil
		}
		return fmt.Errorf("acceso denegado: %s no administra la base '%s'", sess.authRole, sess.currentDB)
	}
	return nil
}

// requireDBAccess es el gate de aislamiento central para todo comando
// que reciba el nombre de una base como argumento explícito -- en vez
// de depender de sess.currentDB, ya cubierto por enforceSessionIsolation
// (ver la nota de alcance de esa función y docs/hierarchy.md, sección
// "Alcance actual y siguiente fase"). Aplica exactamente la misma regla
// que UserCanAccessDB / enforceSessionIsolation: el Admin General (o la
// consola local sin autenticar, sess.authRole == "") pasa siempre;
// cualquier otra sesión autenticada solo pasa si db es, literalmente,
// su propia base.
//
// Cierra en falso (fail closed) por construcción, sin caso especial
// para la duda: UserCanAccessDB ya devuelve false si db es vacío o si
// sess.authDatabase es vacío (sesión sin base asignada), así que un
// nombre de base ambiguo o una sesión mal formada deniegan en vez de
// colar la operación. No existe una rama que "continúe" ante la duda.
//
// Se debe llamar con el nombre de base ya resuelto (después de aplicar
// el valor por defecto de sess.currentDB cuando el comando lo admite),
// justo antes de tocar el motor -- ver los ~15-20 puntos de inserción
// listados en docs/hierarchy.md (ANALYZE/OPTIMIZE/STATS/SIZE DB,
// BACKUP/RESTORE/COMPACT, SHOW BLOCKS/INDEXES, CREATE/DROP/RENAME
// BLOCK, DROP DB, resolveDBBlock, y los endpoints HTTP equivalentes en
// http_admin.go).
func requireDBAccess(sess *Session, db string) error {
	if sess == nil || sess.authRole == "" || IsGeneralAdmin(sess.authRole) {
		return nil
	}
	if !UserCanAccessDB(User{Role: sess.authRole, Database: sess.authDatabase}, db) {
		return fmt.Errorf("acceso denegado: %s no administra la base '%s'", sess.authRole, db)
	}
	return nil
}

// authorizeDropUser aplica la misma regla de aislamiento que
// authorizeCreateUser, pero para DROP USER: hoy cualquier rol con
// privilegio de administrador podía borrar cualquier usuario por
// username, sin importar su base (ver "Otros pendientes razonables" en
// docs/hierarchy.md). target es el User a borrar (ya cargado por el
// llamador); sess es quien ejecuta el comando. eng puede ser nil, misma
// razón y mismo comportamiento fail-closed que en authorizeCreateUser.
//
// La consola local sin autenticar (sess.authRole == "") conserva el
// comportamiento histórico. El Admin General puede borrar a cualquiera.
// Un ADMIN/SUBADMIN solo puede borrar SUBADMIN/DEVELOPER/USER dentro de
// su propia base -- nunca a otro ADMIN, nunca al ADMIN_GENERAL, y nunca
// a nadie fuera de su base, ni siquiera por error/duda: si target no
// tiene rol reconocible o no tiene base asignada, se deniega. Un
// DEVELOPER/USER con el grant "manage_users" (acl.go) puede borrar
// DEVELOPER/USER en su propia base -- nunca SUBADMIN, mismo límite que
// authorizeCreateUser impone del lado de creación.
func authorizeDropUser(eng *Engine, sess *Session, target User) error {
	if sess == nil || sess.authRole == "" {
		return nil
	}
	if IsGeneralAdmin(sess.authRole) {
		return nil
	}
	callerRole := strings.ToUpper(sess.authRole)
	targetRole, ok := normalizeRole(target.Role)
	if callerRole == RoleAdmin || callerRole == RoleSubadmin {
		if !ok || targetRole == RoleGeneralAdmin || targetRole == RoleAdmin {
			return fmt.Errorf("solo %s puede borrar usuarios con rol %s", RoleGeneralAdmin, target.Role)
		}
		if sess.authDatabase == "" || target.Database != sess.authDatabase {
			return fmt.Errorf("no puede borrar usuarios fuera de su propia base (%s)", sess.authDatabase)
		}
		return nil
	}
	if !ok || targetRole == RoleGeneralAdmin || targetRole == RoleAdmin || targetRole == RoleSubadmin {
		return fmt.Errorf("el rol %s no tiene permiso para borrar usuarios con rol %s", sess.authRole, target.Role)
	}
	if eng == nil || sess.authDatabase == "" || target.Database != sess.authDatabase ||
		!eng.hasGrantedAccess(sess.authUser, sess.authDatabase, "*", "manage_users") {
		return fmt.Errorf("el rol %s no tiene permiso para borrar usuarios", sess.authRole)
	}
	return nil
}
