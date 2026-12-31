package orm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Schreibwege der Verified-Modelle. Vor jeder Änderung wird die Zeile gelesen
// und geprüft, sonst bekäme eine veränderte Zeile durch ein harmloses Update
// einen gültigen Hash. Der neue Hash entsteht aus den gelesenen und den
// zugewiesenen Werten im Speicher, nie durch erneutes Lesen.

// sealedRow ist eine Zeile eines Verified-Models.
type sealedRow struct {
	cell    cellRef
	geo     string
	raws    []any      // erfasste Spalten in macCols-Reihenfolge, gelesen auch row_mac
	foreign []macEntry // nur aus einem gültigen Hash übernommen
	keyID   string     // Schlüssel des gültigen Hashes
	invalid error      // nil: der gelesene Hash ist gültig
	stale   bool       // gültig, deckt aber nicht genau die heutigen Spalten ab
	// ambiguous: mehrere Zeilen tragen diesen Primärschlüssel.
	ambiguous bool
}

func (r *sealedRow) set(m *model, column string, v any) { r.raws[m.macIndex(column)] = v }

// rewritable meldet, warum die Zeile nicht neu versiegelt werden darf.
func (r *sealedRow) rewritable(m *model) error {
	if r.ambiguous || !m.opts.sealOnly {
		return r.invalid
	}
	return nil
}

// sealValues versiegelt eine vollständig geschriebene Zeile; vals beginnt mit
// den erfassten Spalten in macCols-Reihenfolge.
func (d *DB) sealValues(m *model, cell cellRef, vals []any) ([]byte, error) {
	return d.sealRow(m, &sealedRow{cell: cell, raws: vals[:len(m.macCols)]})
}

func (d *DB) sealRow(m *model, r *sealedRow) ([]byte, error) {
	keyID, keys, err := d.sealingKey(r)
	if err != nil {
		return nil, fmt.Errorf("orm: %s versiegeln: %w", m.name, err)
	}
	fields := keys.fields.Get().(*fieldMAC)
	defer keys.fields.Put(fields)
	entries := make([]macEntry, 0, len(m.macCols)+len(r.foreign))
	for i := range m.macCols {
		col := &m.macCols[i]
		check, _, err := fields.sum(col, r.raws[i])
		if err != nil {
			return nil, fmt.Errorf("orm: %s.%s versiegeln: %w", m.name, col.name, err)
		}
		entries = append(entries, macEntry{tag: col.tag, check: check})
	}
	entries = append(entries, r.foreign...)
	_, source := d.integrityProvider()
	blob := encodeRowMAC(source, keyID, entries)
	return append(blob, rowSum(keys.row, blob, r.cell)...), nil
}

// sealingKey: fremde Prüfwerte gelten nur unter dem Schlüssel, der sie erzeugt
// hat. Solche Zeilen behalten ihn, sonst meldete die Generation, die die Spalte
// kennt, eine Veränderung.
func (d *DB) sealingKey(r *sealedRow) (string, *macKeys, error) {
	if len(r.foreign) == 0 {
		return d.currentMACKey()
	}
	keys, err := d.macKey(r.keyID)
	return r.keyID, keys, err
}

// --- Gesperrt lesen ---

// readSealed liest Zeilen eines Verified-Models und prüft jede; eine ungültige
// ist kein Fehler, sondern steht in invalid.
func (d *DB) readSealed(ctx context.Context, q queryer, m *model, where string, args []any, tail string) ([]*sealedRow, error) {
	cols := selectList(m)
	if m.tenanted() {
		cols += `, tenant_id`
	}
	rows, err := q.QueryContext(ctx, fmt.Sprintf("SELECT %s, geo FROM %q", cols, m.table)+where+tail, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*sealedRow
	for rows.Next() {
		r, err := d.scanSealed(rows, m)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) scanSealed(rows *sql.Rows, m *model) (*sealedRow, error) {
	width := m.selectWidth()
	n := width + 1 // geo
	if m.tenanted() {
		n++
	}
	raws := make([]any, n)
	ptrs := make([]any, n)
	for i := range raws {
		ptrs[i] = &raws[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	r := &sealedRow{cell: cellRef{table: m.table}, raws: raws[:width]}
	r.cell.pk, _ = rawString(raws[m.pkPos])
	if m.tenanted() {
		r.cell.tenant, _ = rawString(raws[width])
	}
	r.geo, _ = rawString(raws[n-1])
	mac, err := d.verifyRow(m, r.cell, r.raws)
	if err != nil {
		r.invalid = err
		return r, nil
	}
	r.foreign, r.keyID = foreignEntries(m, mac.entries), mac.keyID
	r.stale = len(r.foreign) > 0 || len(mac.entries) != len(m.macCols)
	return r, nil
}

// lockSealed liest Zeilen gesperrt; where und tail wie in readSealed.
func (d *DB) lockSealed(ctx context.Context, h Handle, m *model, where string, args []any, tail string) ([]*sealedRow, error) {
	rows, err := d.readSealed(ctx, h.q(), m, where, args, tail+d.dial.forUpdate())
	markAmbiguous(m, rows)
	return rows, err
}

// markAmbiguous: ein Primärschlüssel in mehreren Geo-Partitionen träfe beim
// Schreiben beide Zeilen.
func markAmbiguous(m *model, rows []*sealedRow) {
	seen := map[string]*sealedRow{}
	for _, r := range rows {
		if first := seen[r.cell.pk]; first != nil {
			err := integrityError(m, r.cell.pk, "Primärschlüssel kommt mehrfach vor")
			first.ambiguous, first.invalid = true, err
			r.ambiguous, r.invalid = true, err
		}
		seen[r.cell.pk] = r
	}
}

// pkScope ist das WHERE für die Zeile id im Geltungsbereich des Aufrufs.
func (d *DB) pkScope(ctx context.Context, m *model, id string, tenant ID) (string, []any) {
	where, args := fmt.Sprintf(" WHERE %q = ?", m.pk.column), []any{id}
	if m.tenanted() {
		where += ` AND tenant_id = ?`
		args = append(args, tenant.String())
	}
	return d.scopeToHome(ctx, m, where, args)
}

// lockByPK sperrt die Zeile id und prüft, ob sie neu versiegelt werden darf.
func (d *DB) lockByPK(ctx context.Context, h Handle, m *model, id string, tenant ID) (*sealedRow, error) {
	where, args := d.pkScope(ctx, m, id, tenant)
	rows, err := d.lockSealed(ctx, h, m, where, args, "")
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	return rows[0], rows[0].rewritable(m)
}

// nextVersion zählt wie "Spalte + 1" in der Datenbank.
func nextVersion(raw any) any {
	if n, ok := rawInt(raw); ok {
		return n + 1
	}
	return nil
}

// --- Repository ---

// updateSealed ist Update für Verified; vals sind die Werte der änderbaren
// Felder und Suchindizes.
func (r *repo[T]) updateSealed(ctx context.Context, rv reflect.Value, tenant ID, vals []any, oldVersion int64) error {
	d, m := r.h.db(), r.m
	pk := rv.FieldByIndex(m.pk.index).Interface().(ID).String()
	write := func(h Handle, row *sealedRow, seen []byte) (bool, error) {
		mac, err := r.sealUpdate(row, vals, oldVersion)
		if err != nil {
			return false, err
		}
		args := append(slices.Clip(vals), mac, pk)
		if m.tenanted() {
			args = append(args, tenant.String())
		}
		if m.version != nil {
			args = append(args, oldVersion)
		}
		update, args := d.scopeSwap(m.sqlc.update, args, row.geo, seen)
		res, err := h.q().ExecContext(ctx, update, args...)
		if err != nil {
			return false, constraintErr(err, ErrInvalidReference)
		}
		n, err := res.RowsAffected()
		if n > 0 && m.version != nil {
			setVersion(h, rv.FieldByIndex(m.version.index), oldVersion+1)
		}
		return n > 0, err
	}
	if !r.h.inTx() {
		row, seen, err := d.readForSwap(ctx, m, pk, tenant)
		if err != nil {
			return err
		}
		if seen != nil {
			if hit, err := write(r.h, row, seen); hit || err != nil {
				return err
			}
		}
	}
	return inTransaction(ctx, r.h, func(h Handle) error {
		row, err := d.lockByPK(ctx, h, m, pk, tenant)
		if err != nil {
			return err
		}
		hit, err := write(h, row, nil)
		if err == nil && !hit {
			err = ErrNotFound
		}
		return err
	})
}

// sealUpdate trägt vals in die gelesene Zeile ein und liefert deren neuen Hash.
func (r *repo[T]) sealUpdate(row *sealedRow, vals []any, oldVersion int64) ([]byte, error) {
	m := r.m
	if m.version != nil {
		if stored, _ := rawInt(row.raws[m.macIndex(m.version.column)]); stored != oldVersion {
			return nil, ErrVersionConflict
		}
	}
	for i, f := range m.updateFields {
		row.set(m, f.column, vals[i])
	}
	for i, f := range m.updateLookups {
		row.set(m, f.lookupColumn(), vals[len(m.updateFields)+i])
	}
	return r.h.db().sealRow(m, row)
}

// readForSwap liest eine Zeile ungesperrt, um sie danach nur zu ändern, wenn
// dort noch der gelesene Hash steht: Jede Änderung über ORM++ erneuert ihn. Das
// spart gegenüber einer Transaktion zwei von vier Wegen zur Datenbank. Eine
// fremde Änderung dazwischen bleibt erkennbar, denn der neue Hash entsteht aus
// den geprüften Werten. seen ist nil, wenn die Zeile noch keinen Hash trägt.
func (d *DB) readForSwap(ctx context.Context, m *model, id string, tenant ID) (row *sealedRow, seen []byte, err error) {
	where, args := d.pkScope(ctx, m, id, tenant)
	rows, err := d.readSealed(ctx, d.qr(), m, where, args, "")
	if err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return nil, nil, ErrNotFound
	}
	markAmbiguous(m, rows)
	seen, _ = rows[0].raws[len(m.macCols)].([]byte)
	return rows[0], seen, rows[0].rewritable(m)
}

// scopeSwap ergänzt eine Änderung nach Primärschlüssel um den erwarteten Hash
// und die Region der gelesenen Zeile.
func (d *DB) scopeSwap(query string, args []any, geo string, seen []byte) (string, []any) {
	if seen != nil {
		query += fmt.Sprintf(" AND %q = ?", rowMACColumn)
		args = append(args, seen)
	}
	cond, args := d.geoIs(geo, args)
	return query + ` AND ` + cond, args
}

// upsertSealed liest, prüft und ändert oder legt an; ein ON CONFLICT DO UPDATE
// überschriebe die Zeile ungeprüft. vals sind die Werte des Inserts, current die
// für eine vorhandene Zeile.
func (r *repo[T]) upsertSealed(ctx context.Context, rv reflect.Value, tenant ID, vals, current []any, check bool) error {
	d, m := r.h.db(), r.m
	pk := rv.FieldByIndex(m.pk.index).Interface().(ID).String()
	if !r.h.inTx() {
		var done bool
		err := retryConflicts(ctx, func() (err error) {
			row, seen, err := d.readForSwap(ctx, m, pk, tenant)
			switch {
			case errors.Is(err, ErrNotFound):
				done, err = r.insertIfFree(ctx, r.h, rv, vals, check)
			case err == nil && seen != nil:
				done, err = r.rewrite(ctx, r.h, rv, row, tenant, current, seen)
			}
			return err
		})
		// Wer den Wettlauf ohne Sperre immer wieder verliert, stellt sich an der Sperre an.
		if done || err != nil && !isRetryable(err) {
			return err
		}
	}
	return inTransaction(ctx, r.h, func(h Handle) error {
		// Zweimal: Die Zeile kann zwischen Lesen und Anlegen entstanden sein.
		for range 2 {
			row, err := d.lockByPK(ctx, h, m, pk, tenant)
			if err == nil {
				hit, err := r.rewrite(ctx, h, rv, row, tenant, current, nil)
				if err == nil && !hit {
					err = ErrNotFound
				}
				return err
			}
			if !errors.Is(err, ErrNotFound) {
				return err
			}
			if done, err := r.insertIfFree(ctx, h, rv, vals, check); done || err != nil {
				return err
			}
		}
		return fmt.Errorf("%w: %s(%s)", ErrUniqueConflict, m.name, m.pk.name)
	})
}

// insertNew legt die Zeile an, wenn kein Unique-Constraint sie belegt.
func (r *repo[T]) insertNew(ctx context.Context, h Handle, rv reflect.Value, vals []any) (bool, error) {
	res, err := h.q().ExecContext(ctx, r.m.sqlc.insert+" ON CONFLICT DO NOTHING", vals...)
	if err != nil {
		return false, constraintErr(err, ErrInvalidReference)
	}
	n, err := res.RowsAffected()
	if n > 0 {
		bound := repo[T]{h: h, m: r.m}
		bound.startVersion(rv)
	}
	return n > 0, err
}

// rewrite ist der Update-Teil von upsertSealed; seen wie in scopeSwap.
func (r *repo[T]) rewrite(ctx context.Context, h Handle, rv reflect.Value, row *sealedRow, tenant ID, vals []any, seen []byte) (bool, error) {
	d, m := r.h.db(), r.m
	if m.sqlc.upsertUpdate == "" {
		return true, nil
	}
	var args []any
	for _, f := range m.updateFields {
		i := m.macIndex(f.column)
		if f.version {
			row.raws[i] = nextVersion(row.raws[i]) // zählt die Datenbank
			continue
		}
		if vals[i] != "" || !f.emptyIsUnset() {
			row.raws[i] = vals[i] // sonst behält die Anweisung den gespeicherten Wert
		}
		args = append(args, vals[i])
	}
	for _, f := range m.updateLookups {
		i := m.macIndex(f.lookupColumn())
		row.raws[i] = vals[i]
		args = append(args, vals[i])
	}
	mac, err := d.sealRow(m, row)
	if err != nil {
		return false, err
	}
	args = append(args, mac, row.cell.pk)
	if m.tenanted() {
		args = append(args, tenant.String())
	}
	update, args := d.scopeSwap(m.sqlc.upsertUpdate, args, row.geo, seen)
	return r.upsertRow(ctx, h, rv, update, args)
}

// --- UpdateSet ---

// sealedChunk begrenzt die Zeilen je Anweisung: Die Datenbank sucht den Wert
// jeder Zeile in einer CASE-Liste, deren Kosten quadratisch wachsen.
const sealedChunk = 100

// updateSealed ist UpdateSet für Verified: alle Zeilen sperren und prüfen, dann
// stapelweise schreiben.
func (q *queryBuilder[T]) updateSealed(parts []setPart, fields []*field, sets []Assignment, where string, args []any) (total int64, err error) {
	d, m := q.r.h.db(), q.r.m
	order := fmt.Sprintf(" ORDER BY %q", m.pk.column)
	write := func(h Handle) error {
		total = 0
		rows, err := d.lockSealed(q.ctx, h, m, where, args, order)
		if err != nil {
			return err
		}
		for _, region := range groupBy(rows, func(r *sealedRow) string { return r.geo }) {
			for chunk := range slices.Chunk(region, sealedChunk) {
				n, err := q.writeSealed(h, chunk, parts, fields, sets)
				if err != nil {
					return err
				}
				total += n
			}
		}
		return nil
	}
	if h := q.r.h; h.inTx() {
		err = atomically(q.ctx, h, func() error { return write(h) })
	} else {
		err = h.db().Tx(q.ctx, func(tx Tx) error { return write(tx) })
	}
	if err != nil {
		return 0, err
	}
	return total, nil
}

// writeSealed schreibt die Zuweisungen samt neuer Hashes in einer Anweisung;
// rows liegen in derselben Region.
func (q *queryBuilder[T]) writeSealed(h Handle, rows []*sealedRow, parts []setPart, fields []*field, sets []Assignment) (int64, error) {
	d, m := q.r.h.db(), q.r.m
	tenant, _ := tenantFrom(q.ctx)
	pks := make([]any, len(rows))
	perRow := make([][]setPart, len(rows))
	for i, row := range rows {
		if err := row.rewritable(m); err != nil {
			return 0, err
		}
		own := slices.Clone(parts)
		if err := q.encryptFor(own, fields, sets, m.cell(tenant, row.cell.pk)); err != nil {
			return 0, err
		}
		mac, err := q.sealParts(row, own)
		if err != nil {
			return 0, err
		}
		pks[i] = row.cell.pk
		perRow[i] = append(own, setPart{columns: []string{rowMACColumn}, values: []any{mac}})
	}
	merged := slices.Clone(perRow[0])
	for i := range merged {
		if last := i == len(merged)-1; last || i < len(fields) && fields[i].encrypted {
			merged[i] = mergeParts(pks, perRow, i)
		}
	}
	in := fmt.Sprintf(" WHERE %q IN (%s)", m.pk.column, strings.TrimSuffix(strings.Repeat("?, ", len(pks)), ", "))
	where, args := d.rowScope(m, tenant.String(), rows[0].geo, in, pks)
	return q.execSet(h, merged, where, args)
}

// mergeParts fasst den Teil at aller Zeilen zu einem Wert je Primärschlüssel
// zusammen.
func mergeParts(pks []any, perRow [][]setPart, at int) setPart {
	out := setPart{columns: perRow[0][at].columns, keys: pks}
	for c := range out.columns {
		for i := range perRow {
			out.values = append(out.values, pks[i], perRow[i][at].values[c])
		}
	}
	return out
}

// sealParts trägt die Zuweisungen in die gelesene Zeile ein und liefert deren
// neuen Hash.
func (q *queryBuilder[T]) sealParts(row *sealedRow, parts []setPart) ([]byte, error) {
	d, m := q.r.h.db(), q.r.m
	for _, p := range parts {
		for i, column := range p.columns {
			at := m.macIndex(column)
			if p.increment {
				row.raws[at] = nextVersion(row.raws[at])
				continue
			}
			// Gehasht wird, was der Treiber speichert: int32 → int64, eigene Typen → Basistyp.
			v, err := driver.DefaultParameterConverter.ConvertValue(p.values[i])
			if err != nil {
				return nil, fmt.Errorf("orm: %s: Wert für %s: %w", m.name, column, err)
			}
			p.values[i], row.raws[at] = v, v
		}
	}
	return d.sealRow(m, row)
}
