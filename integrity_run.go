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
	var failed []error
	for _, m := range models {
		n, err := d.sealModel(ctx, m)
		total += n
		switch {
		case errors.Is(err, errUnsealable):
			failed = append(failed, err)
		case err != nil:
			return total, fmt.Errorf("orm: SealExisting %s: %w", m.name, err)
		}
	}
	if len(failed) > 0 {
		return total, fmt.Errorf("orm: SealExisting: %w", errors.Join(failed...))
	}
	return total, nil
}

// sealModel versiegelt den Bestand eines Models und merkt die Tabelle als versiegelt.
func (d *DB) sealModel(ctx context.Context, m *model) (int64, error) {
	if err := d.checkUniqueKeys(ctx, m); err != nil {
		return 0, err
	}
	// Ältere Instanzen können nach der Umstellung noch 'null' geschrieben haben.
	if _, err := d.settleNulls(ctx, m, integrityBatch); err != nil {
		return 0, err
	}
	n, err := d.sealTable(ctx, m, func(r *sealedRow) bool { return r.invalid != nil })
	if err != nil {
		return n, err
	}
	return n, d.markSealed(ctx, m)
}

// checkUniqueKeys: Ein Primärschlüssel, den ein Mandant zweimal hat, ist ein
// Befund, dann wird nichts versiegelt.
func (d *DB) checkUniqueKeys(ctx context.Context, m *model) error {
	group := fmt.Sprintf("%q", m.pk.column)
	if m.tenanted() {
		group = `"tenant_id", ` + group
	}
	dups, err := queryStrings(ctx, d.q(), fmt.Sprintf("SELECT %q FROM %q GROUP BY %s HAVING COUNT(*) > 1 LIMIT 1",
		m.pk.column, m.table, group), nil)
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
	k := rowKey{pk: r.raws[m.pkPos], geo: r.rawGeo}
	if k.pk == nil {
		k.pk = ""
	}
	if m.tenanted() {
		k.tenant = r.cell.tenant
	}
	return k
}

// sealTable versiegelt die Zeilen neu, die pick auswählt, bis zum höchsten
// Schlüssel vom Beginn: Spätere Zeilen schreibt ORM++ schon versiegelt. Was sich
// nicht versiegeln lässt, nennt der Fehler gesammelt.
func (d *DB) sealTable(ctx context.Context, m *model, pick func(*sealedRow) bool) (total int64, err error) {
	top, err := highestKey(ctx, d.q(), m)
	if err != nil {
		return 0, err
	}
	var failed unsealableRows
	for after := (*rowKey)(nil); ; {
		batch, err := d.sealBatch(ctx, m, after, top, pick)
		if err != nil {
			return total, err
		}
		total += batch.sealed
		failed.add(batch.failed)
		if batch.next == nil {
			return total, failed.err(m)
		}
		after = batch.next
	}
}

var errUnsealable = errors.New("lassen sich nicht versiegeln")

// namedRows begrenzt, wie viele Zeilen die Meldung einzeln nennt.
const namedRows = 20

// unsealableRows sammelt die Zeilen, die sich nicht versiegeln lassen.
type unsealableRows struct {
	count int
	named []error
}

func (u *unsealableRows) add(failed []error) {
	u.count += len(failed)
	u.named = append(u.named, failed[:min(len(failed), namedRows-len(u.named))]...)
}

func (u *unsealableRows) err(m *model) error {
	if u.count == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s: %d Zeilen %w:\n%w", ErrIntegrity, m.name, u.count, errUnsealable, errors.Join(u.named...))
}

// sealedBatch ist das Ergebnis eines Stapels.
type sealedBatch struct {
	next   *rowKey // letzte gelesene Zeile, nil nach dem letzten Stapel
	sealed int64
	failed []error // je Zeile, die sich nicht versiegeln lässt
}

// sealBatch bearbeitet die Zeilen hinter after in einer Transaktion.
func (d *DB) sealBatch(ctx context.Context, m *model, after *rowKey, top any, pick func(*sealedRow) bool) (out sealedBatch, err error) {
	where, args := m.pageWhereUpTo("", nil, after, top)
	tail := m.pageTail(integrityBatch) + d.dial.forUpdate()
	err = d.Tx(ctx, func(tx Tx) error {
		out = sealedBatch{} // die Tx kann wiederholt werden
		var macs [][]any
		// Doppelte Schlüssel stören nicht: geschrieben wird jede Zeile an ihrer Stelle.
		rows, err := d.readSealed(ctx, tx.q(), m, where, args, tail)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.cell.pk == "" || !pick(row) { // ohne Schlüssel gibt es keine Stelle
				continue
			}
			mac, err := d.sealWritten(m, row)
			switch {
			case errors.Is(err, errValueType):
				out.failed = append(out.failed, fmt.Errorf("orm: Zeile %s: %w", row.cell.pk, err))
			case err != nil:
				return fmt.Errorf("orm: Zeile %s: %w", row.cell.pk, err)
			default:
				macs = append(macs, append([]any{mac}, row.key(m).values(m)...))
			}
		}
		if len(rows) == integrityBatch {
			next := rows[len(rows)-1].key(m)
			out.next = &next
		}
		out.sealed = int64(len(macs))
		return d.writeMACs(ctx, tx, m, macs, "", "")
	})
	return out, err
}

// sealWritten versiegelt nur, was in der Form steht, die ORM++ schreibt: Sonst
// gälte die Zeile trotz neuem Hash als verändert.
func (d *DB) sealWritten(m *model, row *sealedRow) ([]byte, error) {
	mac, err := d.sealRow(m, row)
	if err != nil {
		return nil, err
	}
	if column, found := m.unwritten(row.raws); found {
		return nil, fmt.Errorf("orm: %s.%s versiegeln: %w", m.name, column, errValueType)
	}
	return mac, nil
}

// writeMACs setzt Hashes; jede Zeile ist der Hash, dann die Werte zu keyColumns.
// also ist eine weitere Zuweisung; geo, wenn gesetzt, die Region aller Zeilen.
func (d *DB) writeMACs(ctx context.Context, h Handle, m *model, macs [][]any, also, geo string) error {
	if len(macs) == 0 {
		return nil
	}
	columns := m.keyColumns()
	conds := make([]string, len(columns))
	// Fest in der Abfrage, damit eine Änderung nur die eigene Partition anfasst.
	scope := ""
	if len(d.regions) > 0 && d.validGeo(geo) {
		scope = `"geo" = ` + sqlLit(geo)
	}
	if d.writesInBulk() {
		names := []string{"mac", "pk", "geo", "tenant"}[:len(columns)+1]
		kinds := []colKind{kBlob, kText, kText, kText}[:len(columns)+1]
		for i, c := range columns {
			conds[i] = fmt.Sprintf("t.%q = v.%s", c, names[i+1])
		}
		if scope != "" {
			conds = append(conds, "t."+scope)
		}
		_, err := h.q().ExecContext(ctx, fmt.Sprintf("UPDATE %q AS t SET %s%q = v.mac FROM %s AS v(%s) WHERE %s",
			m.table, also, rowMACColumn, d.dial.unnest(kinds), strings.Join(names, ", "), strings.Join(conds, " AND ")),
			columnArrays(macs)...)
		return err
	}
	for i, c := range columns {
		conds[i] = fmt.Sprintf("%q = ?", c)
	}
	if scope != "" {
		conds = append(conds, scope)
	}
	return execEach(ctx, h, fmt.Sprintf("UPDATE %q SET %s%q = ? WHERE %s",
		m.table, also, rowMACColumn, strings.Join(conds, " AND ")), macs)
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
	var seen keyRun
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
			} else if err := m.undecodable(row); err != nil {
				report(err)
			}
			if seen.repeats(row) {
				report(integrityError(m, row.cell.pk, "Primärschlüssel kommt mehrfach vor"))
			}
		}
		if len(rows) < integrityBatch {
			stray, err := d.strayKeys(ctx, m)
			return append(findings, stray...), err
		}
		key := rows[len(rows)-1].key(m)
		after = &key
	}
}

// keyRun merkt, welche Mandanten den laufenden Primärschlüssel schon hatten:
// Zwei Mandanten dürfen ihn in verschiedenen Regionen beide haben.
type keyRun struct {
	pk      string
	tenants []string
}

func (k *keyRun) repeats(r *sealedRow) bool {
	if r.cell.pk != k.pk {
		k.pk, k.tenants = r.cell.pk, k.tenants[:0]
	}
	repeated := slices.Contains(k.tenants, r.cell.tenant)
	k.tenants = append(k.tenants, r.cell.tenant)
	return repeated
}

// strayKeys: Eine Zeile, deren tenant_id oder geo kein Text ist, finden die
// Abfragen nicht mehr, obwohl ihr Hash passt.
func (d *DB) strayKeys(ctx context.Context, m *model) ([]IntegrityFinding, error) {
	// Nur SQLite lässt in einer Text-Spalte andere Speicherklassen zu.
	if d.dial.name() != "sqlite" {
		return nil, nil
	}
	tenant, columns := "''", []string{"geo"}
	if m.tenanted() {
		tenant, columns = "tenant_id", []string{"tenant_id", "geo"}
	}
	var findings []IntegrityFinding
	for _, column := range columns {
		rows, err := queryRaw(ctx, d.qr(), fmt.Sprintf("SELECT %q, %s FROM %q WHERE typeof(%q) <> 'text'",
			m.pk.column, tenant, m.table, column), nil, 2)
		if err != nil {
			return findings, err
		}
		for _, row := range rows {
			pk, _ := rawString(row[0])
			owner, _ := rawString(row[1])
			findings = append(findings, IntegrityFinding{Model: m.name, Tenant: owner, ID: pk,
				Err: integrityError(m, pk, "Feld "+column+" verändert")})
		}
	}
	return findings, nil
}
