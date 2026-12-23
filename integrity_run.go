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
	rows, err := d.lockSealed(ctx, tx, m, fmt.Sprintf(" WHERE %q = ?", m.pk.column), []any{u.pk}, "")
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

// checkUniqueKeys: über den Primärschlüssel geblättert fiele ein doppelter durch.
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

// sealTable versiegelt die Zeilen neu, die pick auswählt.
func (d *DB) sealTable(ctx context.Context, m *model, pick func(*sealedRow) bool) (total int64, err error) {
	for last := ""; ; {
		next, sealed, err := d.sealBatch(ctx, m, last, pick)
		if err != nil {
			return total, err
		}
		total += sealed
		if next == "" {
			return total, nil
		}
		last = next
	}
}

// sealBatch bearbeitet die Zeilen nach dem Schlüssel last in einer
// Transaktion; next ist der letzte gelesene Schlüssel ("" am Ende).
func (d *DB) sealBatch(ctx context.Context, m *model, last string, pick func(*sealedRow) bool) (next string, sealed int64, err error) {
	where := fmt.Sprintf(" WHERE %q > ?", m.pk.column)
	tail := fmt.Sprintf(" ORDER BY %q LIMIT %d", m.pk.column, integrityBatch)
	err = d.Tx(ctx, func(tx Tx) error {
		next = "" // die Tx kann wiederholt werden
		var macs [][]any
		rows, err := d.lockSealed(ctx, tx, m, where, []any{last}, tail)
		if err != nil {
			return err
		}
		for _, row := range rows {
			next = row.cell.pk
			if row.ambiguous || !pick(row) {
				continue
			}
			mac, err := d.sealRow(m, row)
			if err != nil {
				return err
			}
			macs = append(macs, []any{mac, row.cell.pk})
		}
		sealed = int64(len(macs))
		return d.writeMACs(ctx, tx, m, macs)
	})
	return next, sealed, err
}

// writeMACs setzt Hashes; jede Zeile ist (Hash, Primärschlüssel).
func (d *DB) writeMACs(ctx context.Context, tx Tx, m *model, macs [][]any) error {
	if len(macs) == 0 {
		return nil
	}
	if d.writesInBulk() {
		_, err := tx.q().ExecContext(ctx, fmt.Sprintf("UPDATE %q AS t SET %q = v.mac FROM %s AS v(mac, pk) WHERE t.%q = v.pk",
			m.table, rowMACColumn, d.dial.unnest([]colKind{kBlob, kText}), m.pk.column), columnArrays(macs)...)
		return err
	}
	return execEach(ctx, tx, fmt.Sprintf("UPDATE %q SET %q = ? WHERE %q = ?", m.table, rowMACColumn, m.pk.column), macs)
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

func (d *DB) verifyTable(ctx context.Context, m *model) ([]IntegrityFinding, error) {
	// Geblättert über (pk, geo): auch doppelte Schlüssel werden gesehen. Der
	// erste Stapel hat keine Bedingung, sonst entginge ein leerer Schlüssel.
	next := fmt.Sprintf(" WHERE (%[1]q > ? OR %[1]q = ? AND geo > ?)", m.pk.column)
	tail := fmt.Sprintf(" ORDER BY %q, geo LIMIT %d", m.pk.column, integrityBatch)
	var findings []IntegrityFinding
	var previous *sealedRow
	where, args := "", []any(nil)
	for {
		rows, err := d.readSealed(ctx, d.qr(), m, where, args, tail)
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
			return findings, nil
		}
		where, args = next, []any{previous.cell.pk, previous.cell.pk, previous.geo}
	}
}
