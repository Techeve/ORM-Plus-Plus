package orm

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

// EncryptFields ist der In-Place-Migrationsschritt für die
// Nachverschlüsselung: bestehende Klartext-Spalten eines CRUD-Models werden
// in die encrypted-Form überführt, ohne dass die Anwendung Doppel-Felder
// pflegen muss. Voraussetzung wie überall: das Model trägt zum Zeitpunkt
// der Migration bereits das encrypted-Tag auf den genannten Feldern.
//
//	orm.MigrationTo(db, 24,
//	    orm.EncryptFields[core.User]("PasswordHash"),
//	)
//
// Der Schritt liest die Spalten UNTER der Model-Schicht (die Zeilen sind
// noch Klartext — der normale Lesepfad würde am Ciphertext-Parser
// scheitern) und schreibt sie mit dem aktuellen Schlüssel als Ciphertext
// zurück; der Spaltentyp wandert vorab auf BYTEA/BLOB. Am
// Ciphertext-Versionsbyte ist erkennbar, welche Zeilen schon umgezogen
// sind — der Schritt ist idempotent, checkpointfähig (Abbruch setzt beim
// letzten gesicherten Primärschlüssel wieder auf) und läuft über die ganze
// Tabelle, also über alle Mandanten einschließlich SingleTenant.
// lookup-Felder werden mitgezogen: ihre Index-Spalte wird beim Umzug
// befüllt (auch für Zeilen, die schon Ciphertext tragen). Klartext nimmt er
// nur an, solange die Umstellung der Spalte läuft (encrypt_open.go).
func EncryptFields[T any](fields ...string) MigrationStep {
	return &encryptFieldsStep{modelType: reflect.TypeFor[T](), fields: fields}
}

type encryptFieldsStep struct {
	modelType reflect.Type
	fields    []string
}

func (*encryptFieldsStep) migrationStep() {}

// errRowChanged: eine Zeile änderte sich zwischen Lesen und Schreiben.
var errRowChanged = errors.New("orm: Zeile wurde inzwischen geändert")

// rowUpdate ändert eine Zeile, sofern sie noch die gelesenen Werte trägt: die
// Anwendung schreibt während einer Umstellung weiter.
type rowUpdate struct {
	rowKey
	cols  []string // neu zu schreibende Spalten, je mit args
	args  []any
	conds []string
	olds  []any
}

func (u *rowUpdate) set(column string, v any) {
	u.cols, u.args = append(u.cols, column), append(u.args, v)
}

func (u *rowUpdate) expect(column string, old any) {
	if b, ok := old.([]byte); ok && len(b) == 0 {
		// Ein leerer Blob als Parameter käme bei manchen Treibern als NULL an.
		u.conds = append(u.conds, fmt.Sprintf(" AND length(%q) = 0", column))
		return
	}
	u.conds, u.olds = append(u.conds, fmt.Sprintf(" AND %q = ?", column)), append(u.olds, old)
}

func (u *rowUpdate) expectNull(column string) {
	u.conds = append(u.conds, fmt.Sprintf(" AND %q IS NULL", column))
}

// applyRowUpdates schreibt einen Stapel samt also in einer Transaktion.
// changed: diese Zeile hat sich inzwischen geändert, geschrieben ist nichts.
// skipped: Verified-Zeilen, deren Hash-Schlüssel fehlt; cause nennt die erste.
func (d *DB) applyRowUpdates(ctx context.Context, m *model, updates []rowUpdate, also func(tx Tx, cause error) error) (changed *rowKey, skipped int, err error) {
	var cause error
	err = d.Tx(ctx, func(tx Tx) error {
		changed, skipped, cause = nil, 0, nil // die Tx kann wiederholt werden
		for _, u := range updates {
			switch err := d.applyRowUpdate(ctx, tx, m, u); {
			case errors.Is(err, errNoMACKey):
				skipped, cause = skipped+1, cmp.Or(cause, err)
			case errors.Is(err, errRowChanged):
				changed = &u.rowKey
				return err
			case err != nil:
				return err
			}
		}
		if also == nil {
			return nil
		}
		return also(tx, cause)
	})
	if errors.Is(err, errRowChanged) {
		return changed, 0, nil
	}
	if err == nil {
		warnSkipped(m, skipped, cause)
	}
	return nil, skipped, err
}

func (d *DB) applyRowUpdate(ctx context.Context, tx Tx, m *model, u rowUpdate) error {
	if m.opts.verified {
		if err := d.resealUpdate(ctx, tx, m, &u); err != nil {
			return err
		}
	}
	return u.exec(ctx, tx, m)
}

func (u rowUpdate) exec(ctx context.Context, tx Tx, m *model) error {
	sets := make([]string, len(u.cols))
	for i, c := range u.cols {
		sets[i] = fmt.Sprintf("%q = ?", c)
	}
	where, keyArgs := tx.db().rowWhere(m, u.rowKey)
	stmt := fmt.Sprintf("UPDATE %q SET %s", m.table, strings.Join(sets, ", ")) + where + strings.Join(u.conds, "")
	res, err := tx.q().ExecContext(ctx, stmt, slices.Concat(u.args, keyArgs, u.olds)...)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return errRowChanged
	}
	return nil
}

// compiledEncrypt ist ein ausführbarer EncryptFields-Schritt.
type compiledEncrypt struct {
	step   *encryptFieldsStep
	m      *model
	fields []*field
	name   string // Schritt-Schlüssel für Checkpoints
	guard  encryptGuard
}

func (d *DB) compileEncrypt(es *encryptFieldsStep) (*compiledEncrypt, error) {
	m := d.reg.models[es.modelType]
	if m == nil {
		return nil, fmt.Errorf("orm: EncryptFields: Model %s ist nicht registriert", es.modelType.Name())
	}
	if m.kind != kindCRUD {
		return nil, fmt.Errorf("orm: EncryptFields: %s ist event-sourced — dort ist encrypted nicht verfügbar", m.name)
	}
	if len(es.fields) == 0 {
		return nil, fmt.Errorf("orm: EncryptFields[%s] ohne Felder", m.name)
	}
	if d.opts.keys == nil {
		return nil, fmt.Errorf("orm: EncryptFields[%s]: orm.Encryption(...) fehlt", m.name)
	}
	ce := &compiledEncrypt{step: es, m: m}
	for _, name := range es.fields {
		f := m.fieldByName(name)
		if f == nil {
			return nil, fmt.Errorf("orm: EncryptFields: %s.%s ist kein Feld des Models", m.name, name)
		}
		if !f.encrypted {
			return nil, fmt.Errorf("orm: EncryptFields: %s.%s trägt kein encrypted-Tag — erst das Model umstellen", m.name, name)
		}
		ce.fields = append(ce.fields, f)
	}
	ce.name = "encrypt:" + m.name + "." + strings.Join(es.fields, "+")
	return ce, nil
}

// convertEncryptColumns bringt die Spalten des Schritts auf den Binärtyp
// (expanding-Phase; idempotent — schon binäre Spalten sind ein No-op).
func (d *DB) convertEncryptColumns(ctx context.Context, ce *compiledEncrypt) error {
	for _, f := range ce.fields {
		// Die eindeutigen bleiben, solange ältere Instanzen Klartext schreiben: Sie haben sonst keine Prüfung.
		if err := d.dropOwnIndexes(ctx, ce.m.table, f.column, "ix_", "px_"); err != nil {
			return err
		}
		stmts, err := d.dial.blobColumnSQL(d.q(), ce.m.table, f.column)
		if err != nil {
			return err
		}
		for _, stmt := range stmts {
			if err := d.execDDL(ctx, d.q(), stmt); err != nil {
				return fmt.Errorf("orm: %s.%s auf Binärtyp bringen: %w", ce.m.table, f.column, err)
			}
		}
	}
	return nil
}

// dropOwnIndexes entfernt die Indizes von ORM++ auf einer Spalte, die verschlüsselt wird: Ciphertext
// bleibt ohne Index, und der alte nimmt lange Werte nicht mehr auf. prefixes nennt ihre Arten.
func (d *DB) dropOwnIndexes(ctx context.Context, table, column string, prefixes ...string) error {
	names, err := d.dial.columnIndexes(d.q(), table, column)
	if err != nil {
		return fmt.Errorf("orm: Indizes auf %s.%s lesen: %w", table, column, err)
	}
	for _, name := range names {
		if !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			continue
		}
		if err := d.execDDL(ctx, d.q(), "DROP INDEX IF EXISTS "+quoteIdent(name)); err != nil {
			return fmt.Errorf("orm: Index %s auf %s entfernen: %w", name, table, err)
		}
	}
	return nil
}

// dropPlainUniques entfernt die eindeutigen Indizes über dem früheren Klartext.
func (d *DB) dropPlainUniques(ctx context.Context, m *model, fields []*field) error {
	for _, f := range fields {
		if err := d.dropOwnIndexes(ctx, m.table, f.column, "ux_"); err != nil {
			return err
		}
	}
	return nil
}

// writeEncrypted schreibt einen Stapel. Fasst der eindeutige Index über dem Klartext einen
// Ciphertext nicht, fällt er vorzeitig weg: Ein langer Wert hält die Umstellung nicht auf.
func (d *DB) writeEncrypted(ctx context.Context, ce *compiledEncrypt, updates []rowUpdate,
	also func(tx Tx, cause error) error) (*rowKey, error) {
	changed, _, err := d.applyRowUpdates(ctx, ce.m, updates, also)
	if !entryTooLarge(err) {
		return changed, err
	}
	slog.Warn("orm: ein langer Wert passt verschlüsselt in keinen Index, die Eindeutigkeit gilt für ältere Instanzen nicht mehr",
		"tabelle", ce.m.table)
	if err := d.dropPlainUniques(ctx, ce.m, ce.fields); err != nil {
		return nil, err
	}
	changed, _, err = d.applyRowUpdates(ctx, ce.m, updates, also)
	return changed, err
}

// backfillEncrypt verschlüsselt die Bestandszeilen in Batches — checkpointed
// über den Primärschlüssel (wiederaufnehmbar) und drosselbar wie jeder
// Backfill. Zeilen, die schon gültigen Ciphertext tragen, werden nicht neu
// geschrieben (kein Nonce-Wechsel); fehlt nur der Lookup-Index, wird er aus
// dem entschlüsselten Klartext ergänzt.
func (d *DB) backfillEncrypt(ctx context.Context, version int, ce *compiledEncrypt, plan MigrationPlan) error {
	p, err := d.readProgress(ctx, version, ce.name)
	if err != nil || p.state == "done" {
		return err
	}
	if err := d.guardEncrypt(ctx, version, ce); err != nil {
		return err
	}
	var after *rowKey
	if p.lastKey != "" {
		// Gespeichert ist nur der Primärschlüssel: seine Zeilen noch einmal lesen.
		after = &rowKey{pk: p.lastKey, geo: ""}
	}
	last, done := p.lastKey, p.rowsDone
	var stale staleBatch
	for {
		b, err := d.readEncryptBatch(ctx, ce, after, plan.BatchSize)
		if err != nil {
			return err
		}
		if b.rows == 0 {
			break
		}
		started := nowUTC()
		changed, err := d.writeEncryptBatch(ctx, version, ce, b, done+int64(b.rows))
		if err == nil && changed != nil {
			if err = stale.wait(ctx, ce.m, *changed, d.rowAttempts); err == nil {
				continue // Stapel mit dem neuen Stand noch einmal lesen
			}
		}
		if err != nil {
			return fmt.Errorf("orm: EncryptFields %s: %w", ce.name, err)
		}
		stale, done = 0, done+int64(b.rows)
		after, last = &b.last, b.last.pkText()
		throttleBatch(plan.Throttle, b.rows, started)
	}
	if err := d.dial.scrub(ctx, d); err != nil {
		slog.Warn("orm: früherer Klartext steht noch in der Datei, bitte einmal VACUUM ausführen",
			"tabelle", ce.m.table, "fehler", err)
	}
	return d.finishEncrypt(ctx, version, ce, last, done)
}

// encryptBatch ist, was ein gelesener Stapel zu schreiben hat.
type encryptBatch struct {
	updates []rowUpdate
	rows    int
	last    rowKey
}

func (d *DB) readEncryptBatch(ctx context.Context, ce *compiledEncrypt, after *rowKey, limit int) (encryptBatch, error) {
	m := ce.m
	sel := m.keyColumns()
	var values []string
	for _, f := range ce.fields {
		sel = append(sel, f.column)
		values = append(values, f.column)
		if f.lookup {
			sel = append(sel, f.lookupColumn())
		}
	}
	limit, err := d.rowsWithinBytes(ctx, m, values, "", nil, after, limit)
	if err != nil {
		return encryptBatch{}, err
	}
	where, args := m.pageWhere("", nil, after)
	query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(sel...), m.table) + where + m.pageTail(limit)
	rows, err := queryRaw(ctx, d.q(), query, args, len(sel))
	if err != nil {
		return encryptBatch{}, err
	}
	b := encryptBatch{rows: len(rows)}
	for _, raws := range rows {
		key, values := m.splitKey(raws)
		u, err := d.encryptRow(ce, key, values)
		if err != nil {
			return encryptBatch{}, err
		}
		if len(u.cols) > 0 {
			b.updates = append(b.updates, u)
		}
		b.last = key
	}
	return b, nil
}

// writeEncryptBatch schreibt Werte und Fortschritt zusammen.
func (d *DB) writeEncryptBatch(ctx context.Context, version int, ce *compiledEncrypt, b encryptBatch, done int64) (*rowKey, error) {
	changed, err := d.writeEncrypted(ctx, ce, b.updates, func(tx Tx, cause error) error {
		if cause != nil {
			return cause // sonst bliebe Klartext zurück
		}
		return d.writeProgress(ctx, tx.q(), version, ce.name, b.last.pkText(), done, "running")
	})
	return changed, err
}

// encryptRow stellt zusammen, was an einer Zeile zu schreiben ist; values folgt
// den Feldern des Schritts.
func (d *DB) encryptRow(ce *compiledEncrypt, key rowKey, values []any) (rowUpdate, error) {
	u := rowUpdate{rowKey: key}
	cell, err := ce.m.cellAt(key)
	if err != nil {
		return u, err
	}
	for _, f := range ce.fields {
		raw, lookup := values[0], any(nil)
		values = values[1:]
		if f.lookup {
			lookup, values = values[0], values[1:]
		}
		if raw == nil {
			continue // NULL bleibt NULL, Index bleibt NULL
		}
		if err := d.encryptStored(&u, ce.guard, f, cell, raw, lookup); err != nil {
			return u, ce.m.encryptError(f, cell, err)
		}
	}
	return u, nil
}

// encryptStored ergänzt u um den verschlüsselten Wert und seinen Suchindex.
func (d *DB) encryptStored(u *rowUpdate, guard encryptGuard, f *field, cell cellRef, raw, lookup any) error {
	plain, encrypted, err := d.openStored(f, cell, raw)
	if err != nil {
		return err
	}
	// Mit RequireBound wird gar kein Klartext übernommen.
	blob, _ := rawBytes(raw)
	plaintext := len(blob) > 0 && !encrypted && d.opts.requireBound
	if plaintext || encrypted && blob[0] == cipherUnbound && d.rejectsUnbound(cell.table) {
		return ErrUnboundCiphertext
	}
	if err := guard.admits(f, raw, encrypted); err != nil {
		return err
	}
	before := len(u.cols)
	if !encrypted {
		enc, err := encryptValue(d.opts.keys, plain, cell, f.column)
		if err != nil {
			return err
		}
		u.set(f.column, enc)
	}
	if f.lookup {
		lk, err := d.lookupValue(cell, f, string(plain))
		if err != nil {
			return err
		}
		lkBytes, _ := lk.([]byte)
		if stored, _ := rawBytes(lookup); !bytes.Equal(lkBytes, stored) {
			u.set(f.lookupColumn(), lk)
		}
	}
	if len(u.cols) > before {
		u.expect(f.column, raw)
	}
	return nil
}

const unreadableStored = "weder zu öffnen noch sicher als Klartext erkennbar"

// openStored liefert den Klartext eines gespeicherten Werts und ob er schon
// Ciphertext ist.
func (d *DB) openStored(f *field, cell cellRef, raw any) ([]byte, bool, error) {
	blob, ok := rawBytes(raw)
	if !ok {
		return nil, false, fmt.Errorf("unerwarteter Typ %T", raw)
	}
	// Ciphertext ist immer binär gespeichert, Text also Klartext.
	if _, text := raw.(string); text || !looksEncrypted(blob) {
		return blob, false, nil
	}
	plain, err := decryptValue(d.opts.keys, blob, cell, f.column)
	if err == nil {
		return plain, true, nil
	}
	// Ein fehlender Schlüssel darf nie doppelt verschlüsseln: Ciphertext trägt Zufallsbytes und ist praktisch nie UTF-8.
	switch {
	case macKind(f) == dString && !utf8.Valid(blob): // sicher Ciphertext
		return nil, false, fmt.Errorf("%s: %w", unreadableStored, err)
	case d.opts.requireBound || macKind(f) != dString:
		// Kann Klartext sein: die Ursache nennte eine Key-ID, also Bytes des Werts.
		return nil, false, errors.New(unreadableStored)
	}
	return blob, false, nil
}
