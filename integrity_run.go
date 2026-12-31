package orm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// Die Marke sealed:<tabelle> heißt "hier gibt es keine unversiegelten Zeilen".
// Sie schützt nur vor Bedienfehlern: fehlt sie, startet nichts — eine Prüfung
// schaltet sie nie ab.
const sealedMark = "sealed:"

// integrityBatch: Zeilen je Schritt von SealExisting und VerifyIntegrity.
const integrityBatch = 500

// IntegrityFinding ist ein Fund von VerifyIntegrity. Tenant und ID stehen wie
// gelesen da und können selbst verändert sein.
type IntegrityFinding struct {
	Model  string
	Tenant string
	ID     string
	Err    error
}

// --- Prüfungen beim Start ---

func (d *DB) checkIntegrityKey() error {
	if !slices.ContainsFunc(d.reg.ordered, func(m *model) bool { return m.opts.verified }) {
		return nil
	}
	if _, _, err := d.currentMACKey(); err != nil {
		return fmt.Errorf("orm: Schlüssel für orm.Verified: %w", err)
	}
	return nil
}

// checkSealed lehnt den Start ab, wenn ein prüfendes Model Zeilen ohne Hash
// haben könnte.
func (d *DB) checkSealed(ctx context.Context) error {
	if !slices.ContainsFunc(d.reg.ordered, (*model).checksReads) {
		return nil
	}
	for _, m := range d.reg.ordered {
		if !m.checksReads() {
			continue
		}
		cols, err := d.dial.tableColumns(d.q(), m.table)
		if err != nil || len(cols) == 0 {
			if err != nil {
				return err
			}
			continue // wird versiegelt angelegt
		}
		mark, err := d.readProgress(ctx, 0, sealedMark+m.table)
		if err != nil {
			return err
		}
		if mark.state != "done" {
			return fmt.Errorf("%w: %s ist nicht versiegelt — zuerst mit orm.Verified(orm.SealOnly()) starten, "+
				"nach FinalizeMigration SealExisting aufrufen, dann SealOnly entfernen", ErrIntegrity, m.name)
		}
	}
	return d.checkSealedSources(ctx)
}

// checkSealedSources: ReplaceModel in ein prüfendes Model braucht eine
// Alt-Tabelle mit Hashes.
func (d *DB) checkSealedSources(ctx context.Context) error {
	st, err := d.readSchemaState(ctx)
	if err != nil || st.current == 0 || d.schemaVersion <= st.current {
		return err
	}
	pending, err := d.compileSteps(st.current+1, d.schemaVersion)
	if err != nil {
		return err
	}
	for _, vs := range pending {
		for _, cr := range vs.replaces {
			if !cr.oldM.opts.verified {
				continue
			}
			cols, err := d.dial.tableColumns(d.q(), cr.oldM.table)
			if err != nil {
				return err
			}
			if len(cols) == 0 {
				continue // schon ersetzt
			}
			mark, err := d.readProgress(ctx, 0, sealedMark+cr.oldM.table)
			if err != nil {
				return err
			}
			if mark.state != "done" {
				return fmt.Errorf("%w: ReplaceModel nach %s liest %s, das nicht versiegelt ist — das alte Model zuerst "+
					"mit orm.Verified(orm.SealOnly()) einführen und SealExisting aufrufen", ErrIntegrity, cr.newM.name, cr.oldM.table)
			}
		}
	}
	return nil
}

func (d *DB) markSealed(ctx context.Context, m *model) error {
	return d.writeProgress(ctx, d.q(), 0, sealedMark+m.table, "", 0, "done")
}

// checkSources: Eine versiegelte Alt-Tabelle wird beim Lesen geprüft, auch wenn das Ziel
// nur versiegelt. Sonst bekäme ein veränderter Wert dort einen gültigen Hash.
func (d *DB) checkSources(ctx context.Context, pending []versionSteps) error {
	for _, vs := range pending {
		for _, cr := range vs.replaces {
			mark, err := d.readProgress(ctx, 0, sealedMark+cr.oldM.table)
			if err != nil {
				return err
			}
			if mark.state != "done" {
				continue
			}
			if p, _ := d.integrityProvider(); p == nil {
				return fmt.Errorf("%w: %s ist versiegelt — ReplaceModel braucht orm.Integrity oder orm.Encryption",
					ErrIntegrity, cr.oldM.table)
			}
			if cr.oldM, err = compileOld(cr.step, cr.newM, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// unsealTargets: Aus einer unversiegelten Quelle entsteht keine versiegelte Tabelle.
func (d *DB) unsealTargets(ctx context.Context, pending []versionSteps) error {
	for _, vs := range pending {
		for _, cr := range vs.replaces {
			if !cr.newM.opts.verified || cr.oldM.opts.verified {
				continue
			}
			if _, err := d.q().ExecContext(ctx, `DELETE FROM ormpp_migration_progress
				WHERE version = 0 AND step = ?`, sealedMark+cr.newM.table); err != nil {
				return err
			}
		}
	}
	return nil
}

// dropSealedMarks: ein Model ohne Verified schreibt ohne Hash, seine Marke gilt
// dann nicht mehr. Nur eine neuere Generation ändert das; eine Alt-Instanz
// während einer Migration oder ein verweigerter Start löscht nichts.
func (d *DB) dropSealedMarks(ctx context.Context, st schemaState) error {
	var steps []any
	for _, m := range d.reg.ordered {
		if !m.opts.verified {
			steps = append(steps, sealedMark+m.table)
		}
	}
	if len(steps) == 0 || d.schemaVersion <= st.current || d.schemaVersion < st.target {
		return nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(steps)), ", ")
	_, err := d.q().ExecContext(ctx,
		`DELETE FROM ormpp_migration_progress WHERE version = 0 AND step IN (`+placeholders+`)`, steps...)
	return err
}

// --- Umstellungen (bind, EncryptFields) ---

// resealUpdate ergänzt eine Umstellung um den neuen Hash. Ist der alte ungültig,
// bleibt er stehen: die Zeile wird umgestellt, aber nicht gültig. Fehlt nur der
// Schlüssel, meldet errNoMACKey die Zeile — ohne neuen Hash wäre sie verloren.
func (d *DB) resealUpdate(ctx context.Context, tx Tx, m *model, u *rowUpdate) error {
	where, args := d.rowWhere(m, u.rowKey)
	rows, err := d.lockSealed(ctx, tx, m, where, args, "")
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errRowChanged
	}
	row := rows[0]
	if errors.Is(row.invalid, errNoMACKey) {
		return row.invalid
	}
	if row.invalid != nil {
		return nil
	}
	for i, column := range u.cols {
		row.set(m, column, u.args[i])
	}
	mac, err := d.sealRow(m, row)
	if err != nil {
		return err
	}
	u.cols, u.args = append(slices.Clip(u.cols), rowMACColumn), append(slices.Clip(u.args), mac)
	return nil
}

// warnSkipped: der Start scheitert nicht, das Lesen meldet die Zeilen.
func warnSkipped(m *model, skipped int, cause error) {
	if skipped > 0 {
		slog.Warn("orm: Zeilen bleiben unverändert, der Schlüssel ihres Hashes fehlt",
			"tabelle", m.table, "zeilen", skipped, "erste", cause)
	}
}

// --- SealExisting ---

// SealExisting versiegelt den Bestand aller Modelle mit orm.SealOnly, über
// alle Tenants. Zeilen mit gültigem Hash bleiben unberührt. Liefert die Zahl
// der versiegelten Zeilen. Die Migration muss abgeschlossen sein.
func (d *DB) SealExisting(ctx context.Context) (int64, error) {
	if !d.migrated {
		return 0, fmt.Errorf("orm: Migrate muss vor SealExisting laufen")
	}
	var models []*model
	for _, m := range d.reg.ordered {
		if m.opts.sealOnly {
			models = append(models, m)
		}
	}
	if len(models) == 0 {
		return 0, fmt.Errorf("orm: SealExisting: kein Model mit orm.Verified(orm.SealOnly()) registriert")
	}
	// Sonst könnte eine ältere Generation noch ohne Hash schreiben.
	st, err := d.readSchemaState(ctx)
	if err != nil {
		return 0, err
	}
	if st.phase != phaseIdle || st.current != d.schemaVersion || st.target != 0 {
		return 0, fmt.Errorf("orm: SealExisting (Stand v%d, Phase %q): %w", st.current, st.phase, ErrMigrationPending)
	}
	var total int64
	unsealed := func(r *sealedRow) bool { return r.invalid != nil }
	for _, m := range models {
		if err := d.checkUniqueKeys(ctx, m); err != nil {
			return total, err
		}
		n, err := d.sealTable(ctx, m, unsealed)
		total += n
		if err != nil {
			return total, fmt.Errorf("orm: SealExisting %s: %w", m.name, err)
		}
		if err := d.markSealed(ctx, m); err != nil {
			return total, err
		}
	}
	return total, nil
}

// checkUniqueKeys: ein doppelter Primärschlüssel ist ein Befund, dann wird nichts versiegelt.
func (d *DB) checkUniqueKeys(ctx context.Context, m *model) error {
	dups, err := queryStrings(ctx, d.q(), fmt.Sprintf("SELECT %[1]q FROM %[2]q GROUP BY %[1]q HAVING COUNT(*) > 1 LIMIT 1",
		m.pk.column, m.table), nil)
	if err != nil {
		return err
	}
	if len(dups) > 0 {
		return integrityError(m, dups[0], "Primärschlüssel kommt mehrfach vor")
	}
	return nil
}

// key ist die Stelle der Zeile; der Primärschlüssel bleibt roh, damit sich auch
// hinter einem binär gespeicherten weiterblättern lässt.
func (r *sealedRow) key(m *model) rowKey {
	k := rowKey{pk: r.raws[m.pkPos], geo: r.geo}
	if k.pk == nil {
		k.pk = ""
	}
	if m.tenanted() {
		k.tenant = r.cell.tenant
	}
	return k
}

// sealTable versiegelt die Zeilen neu, die pick auswählt.
func (d *DB) sealTable(ctx context.Context, m *model, pick func(*sealedRow) bool) (total int64, err error) {
	for after := (*rowKey)(nil); ; {
		next, sealed, err := d.sealBatch(ctx, m, after, pick)
		if err != nil {
			return total, err
		}
		total += sealed
		if next == nil {
			return total, nil
		}
		after = next
	}
}

// sealBatch bearbeitet die Zeilen hinter after in einer Transaktion; next ist
// die letzte gelesene (nil am Ende).
func (d *DB) sealBatch(ctx context.Context, m *model, after *rowKey, pick func(*sealedRow) bool) (next *rowKey, sealed int64, err error) {
	where, args := m.pageWhere("", nil, after)
	tail := m.pageTail(integrityBatch) + d.dial.forUpdate()
	err = d.Tx(ctx, func(tx Tx) error {
		next = nil // die Tx kann wiederholt werden
		var macs [][]any
		// Doppelte Schlüssel stören nicht: geschrieben wird jede Zeile an ihrer Stelle.
		rows, err := d.readSealed(ctx, tx.q(), m, where, args, tail)
		if err != nil {
			return err
		}
		for _, row := range rows {
			key := row.key(m)
			next = &key
			if row.cell.pk == "" || !pick(row) { // ohne Schlüssel gibt es keine Stelle
				continue
			}
			mac, err := d.sealRow(m, row)
			if err != nil {
				return fmt.Errorf("orm: Zeile %s: %w", row.cell.pk, err)
			}
			values := []any{mac, key.pk, key.geo}
			if m.tenanted() {
				values = append(values, key.tenant)
			}
			macs = append(macs, values)
		}
		sealed = int64(len(macs))
		return d.writeMACs(ctx, tx, m, macs)
	})
	return next, sealed, err
}

// writeMACs setzt Hashes; jede Zeile ist der Hash, dann die Werte zu keyColumns.
func (d *DB) writeMACs(ctx context.Context, tx Tx, m *model, macs [][]any) error {
	if len(macs) == 0 {
		return nil
	}
	columns := m.keyColumns()
	conds := make([]string, len(columns))
	if d.writesInBulk() {
		names := []string{"mac", "pk", "geo", "tenant"}[:len(columns)+1]
		kinds := []colKind{kBlob, kText, kText, kText}[:len(columns)+1]
		for i, c := range columns {
			conds[i] = fmt.Sprintf("t.%q = v.%s", c, names[i+1])
		}
		_, err := tx.q().ExecContext(ctx, fmt.Sprintf("UPDATE %q AS t SET %q = v.mac FROM %s AS v(%s) WHERE %s",
			m.table, rowMACColumn, d.dial.unnest(kinds), strings.Join(names, ", "), strings.Join(conds, " AND ")),
			columnArrays(macs)...)
		return err
	}
	for i, c := range columns {
		conds[i] = fmt.Sprintf("%q = ?", c)
	}
	return execEach(ctx, tx, fmt.Sprintf("UPDATE %q SET %q = ? WHERE %s",
		m.table, rowMACColumn, strings.Join(conds, " AND ")), macs)
}

// refreshSeals bringt am Ende einer Migration alle gültigen Hashes auf die
// heutigen Spalten. Sonst machte ein später geänderter default oder ein wieder
// verwendeter Feldname echte Zeilen ungültig. Ungültige bleiben ungültig.
func (d *DB) refreshSeals(ctx context.Context) error {
	pick := func(r *sealedRow) bool {
		if r.invalid != nil || !r.stale {
			return false
		}
		r.foreign = nil // keine ältere Generation liest diese Spalten mehr
		return true
	}
	for _, m := range d.reg.ordered {
		if !m.opts.verified {
			continue
		}
		if _, err := d.sealTable(ctx, m, pick); err != nil {
			return fmt.Errorf("orm: Hashes von %s nachziehen: %w", m.name, err)
		}
	}
	return nil
}

// --- VerifyIntegrity ---

// VerifyIntegrity prüft alle Zeilen aller Verified-Modelle (auch SealOnly)
// über alle Tenants. Ungültige Zeilen sind Funde, Datenbankfehler ein error.
func (d *DB) VerifyIntegrity(ctx context.Context) ([]IntegrityFinding, error) {
	if !d.migrated {
		return nil, fmt.Errorf("orm: Migrate muss vor VerifyIntegrity laufen")
	}
	var findings []IntegrityFinding
	for _, m := range d.reg.ordered {
		if !m.opts.verified {
			continue
		}
		found, err := d.verifyTable(ctx, m)
		if err != nil {
			return findings, fmt.Errorf("orm: VerifyIntegrity %s: %w", m.name, err)
		}
		findings = append(findings, found...)
	}
	return findings, nil
}

// verifyTable blättert über (pk, geo): auch doppelte Schlüssel werden gesehen.
func (d *DB) verifyTable(ctx context.Context, m *model) ([]IntegrityFinding, error) {
	var findings []IntegrityFinding
	var previous *sealedRow
	var after *rowKey
	for {
		where, args := m.pageWhere("", nil, after)
		rows, err := d.readSealed(ctx, d.qr(), m, where, args, m.pageTail(integrityBatch))
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			report := func(err error) {
				findings = append(findings, IntegrityFinding{Model: m.name, Tenant: row.cell.tenant, ID: row.cell.pk, Err: err})
			}
			if row.invalid != nil {
				report(row.invalid)
			}
			if previous != nil && previous.cell.pk == row.cell.pk {
				report(integrityError(m, row.cell.pk, "Primärschlüssel kommt mehrfach vor"))
			}
			previous = row
		}
		if len(rows) < integrityBatch {
			stray, err := d.strayTenants(ctx, m)
			return append(findings, stray...), err
		}
		key := previous.key(m)
		after = &key
	}
}

// strayTenants: Eine Zeile, deren tenant_id kein Text ist, findet kein Tenant
// mehr, obwohl ihr Hash passt.
func (d *DB) strayTenants(ctx context.Context, m *model) ([]IntegrityFinding, error) {
	// Nur SQLite lässt in einer Text-Spalte andere Speicherklassen zu.
	if !m.tenanted() || d.dial.name() != "sqlite" {
		return nil, nil
	}
	rows, err := queryRaw(ctx, d.qr(), fmt.Sprintf(
		"SELECT %q, tenant_id FROM %q WHERE typeof(tenant_id) <> 'text'", m.pk.column, m.table), nil, 2)
	var findings []IntegrityFinding
	for _, row := range rows {
		pk, _ := rawString(row[0])
		tenant, _ := rawString(row[1])
		findings = append(findings, IntegrityFinding{Model: m.name, Tenant: tenant, ID: pk,
			Err: integrityError(m, pk, "Feld tenant_id verändert")})
	}
	return findings, err
}
