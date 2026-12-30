package orm

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strings"
)

// Repository ist der typisierte Zugriff auf ein CRUD-Model.
type Repository[T any] interface {
	Insert(ctx context.Context, entity *T) error
	InsertMany(ctx context.Context, entities []*T, opts ...BatchOption) error
	Get(ctx context.Context, id ID) (*T, error)
	GetForUpdate(ctx context.Context, id ID) (*T, error)
	Update(ctx context.Context, entity *T) error
	Upsert(ctx context.Context, entity *T) error
	Delete(ctx context.Context, id ID) error
	SetGeo(ctx context.Context, id ID, home string, opts ...GeoOption) error
	Query(ctx context.Context) QueryBuilder[T]
}

// Repo liefert das Repository für T auf einer DB oder in einer Transaktion.
func Repo[T any](h Handle) Repository[T] {
	m := h.db().reg.models[reflect.TypeFor[T]()]
	return &repo[T]{h: h, m: m}
}

type repo[T any] struct {
	h    Handle
	m    *model
	refs *refBatch // gesetzt: Verweise sammeln statt einzeln prüfen (InsertMany)
}

// scope löst Tenant und Geo aus dem Context auf (fail-closed).
func (r *repo[T]) scope(ctx context.Context) (tenant ID, geo string, err error) {
	tenant, err = r.tenantScope(ctx)
	if err != nil {
		return ID{}, "", err
	}
	geo, err = r.h.db().dataGeo(ctx)
	if err != nil {
		return ID{}, "", err
	}
	return tenant, geo, nil
}

// tenantScope ist der schlanke Scope für Pfade ohne Geo-Bedarf
// (Get/Update/Delete/Queries — Reads filtern nie auf Geo).
// writeScope ist tenantScope für Änderungen: ein archivierter oder halb
// importierter Tenant nimmt keine an.
func (r *repo[T]) writeScope(ctx context.Context) (ID, error) {
	tenant, err := r.tenantScope(ctx)
	if err != nil || !r.m.tenanted() {
		return tenant, err
	}
	return tenant, r.h.db().tenants.verify(ctx, tenant)
}

func (r *repo[T]) tenantScope(ctx context.Context) (ID, error) {
	if r.m == nil {
		return ID{}, fmt.Errorf("orm: Model %T ist nicht registriert", *new(T))
	}
	if r.m.kind == kindEventSourced {
		return ID{}, fmt.Errorf("orm: %s ist event-sourced — orm.New/orm.Load/Append statt CRUD-Repository verwenden", r.m.name)
	}
	if err := r.h.db().checkHome(ctx); err != nil {
		return ID{}, err
	}
	if !r.m.tenanted() {
		return ID{}, nil
	}
	t, ok := tenantFrom(ctx)
	if !ok {
		return ID{}, ErrNoTenant
	}
	return t, nil
}

// prepareWrite validiert Constraints und erzeugt die Insert-Werte —
// in exakt der Spaltenreihenfolge des gecachten Statements (buildSQL).
func (r *repo[T]) prepareWrite(ctx context.Context, e *T, tenant ID, geo string) ([]any, error) {
	d := r.h.db()
	rv := reflect.ValueOf(e).Elem()
	now := nowValue()

	pk := rv.FieldByIndex(r.m.pk.index)
	if pk.Interface().(ID).IsZero() {
		pk.Set(reflect.ValueOf(NewID()))
	}
	cell := r.m.cell(tenant, pk.Interface().(ID).String())

	vals := make([]any, 0, len(r.m.fields)+len(r.m.lookups)+4)
	for _, f := range r.m.fields {
		fv := rv.FieldByIndex(f.index)

		if f.autoCreate && fv.Interface().(timeValue).IsZero() {
			fv.Set(now)
		}
		if f.autoUpdate {
			fv.Set(now)
		}
		if f.hasDefault && fv.IsZero() && !f.nullable {
			fv.Set(f.defaultGo)
		}
		if f.required && fv.IsZero() {
			return nil, fmt.Errorf("%w: %s.%s", ErrRequiredField, r.m.name, f.name)
		}
		if err := checkEnum(r.m, f, fv); err != nil {
			return nil, err
		}
		if err := r.checkRef(ctx, f, fv, tenant); err != nil {
			return nil, err
		}

		v, err := encodeField(d, f, cell, fv)
		if err != nil {
			return nil, err
		}
		vals = append(vals, v)
	}
	for _, f := range r.m.lookups {
		v, err := encodeLookup(d, f, rv.FieldByIndex(f.index))
		if err != nil {
			return nil, err
		}
		vals = append(vals, v)
	}
	if r.m.tenanted() {
		if err := d.tenants.verify(ctx, tenant); err != nil {
			return nil, err
		}
		vals = append(vals, tenant.String())
	}
	vals = append(vals, geo)
	if r.m.opts.geoMode == geoFlexible {
		g, _ := geoFrom(ctx)
		reps, err := d.replicasJSON(g)
		if err != nil {
			return nil, err
		}
		vals = append(vals, reps)
	}
	if r.m.opts.verified {
		mac, err := d.sealValues(r.m, cell, vals)
		if err != nil {
			return nil, err
		}
		vals = append(vals, mac)
	}
	return vals, nil
}

// checkRef verifiziert eine Referenz engine-seitig (zusätzlich zum FK):
// Ziel muss existieren und zum selben Tenant gehören.
func (r *repo[T]) checkRef(ctx context.Context, f *field, fv reflect.Value, tenant ID) error {
	if f.ref == nil {
		return nil
	}
	v := fv
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	target := v.Interface().(ID)
	if target.IsZero() {
		if f.required || f.notNull {
			return fmt.Errorf("%w: %s.%s", ErrRequiredField, r.m.name, f.name)
		}
		return nil
	}
	if r.refs != nil {
		r.refs.add(r.m, f, target.String())
		return nil
	}
	args := []any{target.String()}
	if f.ref.tenanted() {
		args = append(args, tenant.String())
	}
	refSQL, args := r.h.db().scopeToHome(ctx, f.ref, f.refSQL, args)
	if r.h.db().locksRef(f) {
		refSQL += forKeyShare
	}
	var one int
	if err := readQ(r.h).QueryRowContext(ctx, refSQL, args...).Scan(&one); err != nil {
		if err == sql.ErrNoRows {
			return refError(r.m, f, target.String())
		}
		return err
	}
	return nil
}

// forKeyShare hält das Ziel gegen Löschen fest, nicht gegen Änderungen.
const forKeyShare = " FOR KEY SHARE"

// locksRef: Auf ein partitioniertes Ziel gibt es keinen nativen Fremdschlüssel.
// Dort hält nur eine Zeilensperre das Ziel bis zum Schreiben fest.
func (d *DB) locksRef(f *field) bool {
	return f.ref != nil && f.ref.kind == kindCRUD && d.partModel(f.ref)
}

// holdingRefs führt write in einer Transaktion aus, wenn dabei Ziele zu sperren sind.
func (r *repo[T]) holdingRefs(ctx context.Context, rv reflect.Value, fields []*field, write func(*repo[T]) error) error {
	d := r.h.db()
	locks := slices.ContainsFunc(fields, func(f *field) bool { return d.locksRef(f) && !rv.FieldByIndex(f.index).IsZero() })
	if r.h.inTx() || !locks {
		return write(r)
	}
	return d.Tx(ctx, func(tx Tx) error { return write(&repo[T]{h: tx, m: r.m}) })
}

func (r *repo[T]) Insert(ctx context.Context, e *T) error {
	tenant, geo, err := r.scope(ctx)
	if err != nil {
		return err
	}
	return r.holdingRefs(ctx, reflect.ValueOf(e).Elem(), r.m.fields, func(r *repo[T]) error {
		return r.insert(ctx, e, tenant, geo)
	})
}

func (r *repo[T]) insert(ctx context.Context, e *T, tenant ID, geo string) error {
	vals, err := r.prepareWrite(ctx, e, tenant, geo)
	if err != nil {
		return err
	}
	if err := r.checkUniques(ctx, e, tenant); err != nil {
		return err
	}
	_, err = r.h.q().ExecContext(ctx, r.m.sqlc.insert, vals...)
	return constraintErr(err, ErrInvalidReference)
}

// checkUniques prüft Unique-Constraints engine-seitig über ALLE Regionen.
// Nötig auf Geo-Modellen: der physische Unique-Index partitionierter
// Tabellen enthält den Partitionsschlüssel und gilt damit nur pro Geo.
// Läuft topologie-, nicht backend-abhängig — SQLite verhält sich identisch
// (dort fängt zusätzlich der globale Index das Wettlauf-Restrisiko).
func (r *repo[T]) checkUniques(ctx context.Context, e *T, tenant ID) error {
	d := r.h.db()
	if !d.geoEngine(r.m) {
		return nil
	}
	rv := reflect.ValueOf(e).Elem()
	self := rv.FieldByIndex(r.m.pk.index).Interface().(ID)

	var sets [][]*field
	for _, f := range r.m.fields {
		if f.unique {
			sets = append(sets, []*field{f})
		}
	}
	for _, names := range r.m.opts.uniques {
		set := make([]*field, len(names))
		for i, n := range names {
			set[i] = r.m.fieldByName(n)
		}
		sets = append(sets, set)
	}

check:
	for _, set := range sets {
		conds := make([]string, 0, len(set)+2)
		args := make([]any, 0, len(set)+2)
		for _, f := range set {
			// Lookup-Felder vergleichen über die deterministische
			// Index-Spalte — der Ciphertext selbst ist nie gleich.
			col, v := f.column, any(nil)
			var err error
			if f.lookup {
				col = f.lookupColumn()
				v, err = encodeLookup(d, f, rv.FieldByIndex(f.index))
			} else {
				v, err = encodeField(d, f, r.m.cell(tenant, self.String()), rv.FieldByIndex(f.index))
			}
			if err != nil {
				return err
			}
			if v == nil {
				continue check // NULL kollidiert per SQL-Semantik nie
			}
			conds = append(conds, fmt.Sprintf("%q = ?", col))
			args = append(args, v)
		}
		if r.m.tenanted() {
			conds = append(conds, `"tenant_id" = ?`)
			args = append(args, tenant.String())
		}
		conds = append(conds, fmt.Sprintf("%q <> ?", r.m.pk.column))
		args = append(args, self.String())

		query, args := d.scopeToHome(ctx, r.m, fmt.Sprintf(
			"SELECT 1 FROM %q WHERE %s", r.m.table, strings.Join(conds, " AND ")), args)
		var one int
		err := readQ(r.h).QueryRowContext(ctx, query, args...).Scan(&one)
		switch err {
		case sql.ErrNoRows:
		case nil:
			names := make([]string, len(set))
			for i, f := range set {
				names[i] = f.name
			}
			return fmt.Errorf("%w: %s(%s)", ErrUniqueConflict, r.m.name, strings.Join(names, ", "))
		default:
			return err
		}
	}
	return nil
}

func (r *repo[T]) get(ctx context.Context, id ID, lock bool) (*T, error) {
	tenant, err := r.tenantScope(ctx)
	if err != nil {
		return nil, err
	}
	query := r.m.sqlc.getByPK
	args := []any{id.String()}
	if r.m.tenanted() {
		args = append(args, tenant.String())
	}
	query, args = r.h.db().scopeToHome(ctx, r.m, query, args)
	if lock {
		query += r.h.db().dial.forUpdate()
	}
	rows, err := readQ(r.h).QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	list, err := scanModelRows[T](r.h, r.m, tenant, rows)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, ErrNotFound
	}
	// Mehrere Geo-Partitionen: welche Zeile gälte, wäre Zufall.
	if len(list) > 1 && r.m.checksReads() {
		return nil, integrityError(r.m, id.String(), "Primärschlüssel kommt mehrfach vor")
	}
	return list[0], nil
}

func (r *repo[T]) Get(ctx context.Context, id ID) (*T, error) { return r.get(ctx, id, false) }

func (r *repo[T]) GetForUpdate(ctx context.Context, id ID) (*T, error) {
	if !r.h.inTx() {
		return nil, ErrRequiresTx
	}
	// PG/YB: SELECT … FOR UPDATE; SQLite emuliert über die serialisierte
	// Schreib-Connection (txlock=immediate) — verhaltensgleich.
	return r.get(ctx, id, true)
}

func (r *repo[T]) Update(ctx context.Context, e *T) error {
	tenant, err := r.writeScope(ctx)
	if err != nil {
		return err
	}
	return r.holdingRefs(ctx, reflect.ValueOf(e).Elem(), r.m.updateFields, func(r *repo[T]) error {
		return r.update(ctx, e, tenant)
	})
}

func (r *repo[T]) update(ctx context.Context, e *T, tenant ID) error {
	rv := reflect.ValueOf(e).Elem()
	pk := rv.FieldByIndex(r.m.pk.index).Interface().(ID)
	if pk.IsZero() {
		return ErrNotFound
	}

	cell := r.m.cell(tenant, pk.String())
	vals := make([]any, 0, len(r.m.updateFields)+3)
	var oldVersion int64
	for _, f := range r.m.updateFields {
		fv := rv.FieldByIndex(f.index)
		if f.autoUpdate {
			fv.Set(nowValue())
		}
		if f.version {
			// Das Objekt bekommt die neue Version erst nach Erfolg.
			oldVersion = fv.Int()
			vals = append(vals, oldVersion+1)
			continue
		}
		if err := checkEnum(r.m, f, fv); err != nil {
			return err
		}
		if err := r.checkRef(ctx, f, fv, tenant); err != nil {
			return err
		}
		v, err := encodeField(r.h.db(), f, cell, fv)
		if err != nil {
			return err
		}
		vals = append(vals, v)
	}
	for _, f := range r.m.updateLookups {
		v, err := encodeLookup(r.h.db(), f, rv.FieldByIndex(f.index))
		if err != nil {
			return err
		}
		vals = append(vals, v)
	}

	if err := r.checkUniques(ctx, e, tenant); err != nil {
		return err
	}
	if r.m.opts.verified {
		return r.updateSealed(ctx, rv, tenant, vals, oldVersion)
	}
	vals = append(vals, pk.String())
	if r.m.tenanted() {
		vals = append(vals, tenant.String())
	}
	if r.m.version != nil {
		vals = append(vals, oldVersion)
	}
	update, vals := r.h.db().scopeToHome(ctx, r.m, r.m.sqlc.update, vals)
	res, err := r.h.q().ExecContext(ctx, update, vals...)
	if err != nil {
		return constraintErr(err, ErrInvalidReference)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		// Existenz entscheidet: Versionskonflikt oder nicht gefunden.
		if r.m.version != nil {
			if _, err := r.get(ctx, pk, false); err != nil {
				return err
			}
			return ErrVersionConflict
		}
		return ErrNotFound
	}
	if r.m.version != nil {
		setVersion(r.h, rv.FieldByIndex(r.m.version.index), oldVersion+1)
	}
	return nil
}

// setVersion trägt die neue Version ins Objekt ein; scheitert die Tx noch,
// gilt wieder die alte — sonst meldete jeder weitere Versuch einen Konflikt.
func setVersion(h Handle, fv reflect.Value, v int64) {
	old := fv.Int()
	fv.SetInt(v)
	afterRollback(h, func() { fv.SetInt(old) })
}

// upsertRow führt einen Upsert-Schritt aus und meldet, ob er eine Zeile traf.
// Version und Vorgabefelder übernimmt das Objekt aus der gespeicherten Zeile.
func (r *repo[T]) upsertRow(ctx context.Context, h Handle, rv reflect.Value, query string, vals []any) (bool, error) {
	if r.m.sqlc.returning == "" {
		res, err := h.q().ExecContext(ctx, query, vals...)
		if err != nil {
			return false, constraintErr(err, ErrInvalidReference)
		}
		n, err := res.RowsAffected()
		return n > 0, err
	}
	raws := make([]any, len(r.m.sqlc.returned))
	ptrs := make([]any, len(raws))
	for i := range raws {
		ptrs[i] = &raws[i]
	}
	err := h.q().QueryRowContext(ctx, query+r.m.sqlc.returning, vals...).Scan(ptrs...)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, constraintErr(err, ErrInvalidReference)
	}
	return true, r.adopt(h, rv, raws)
}

// adopt trägt die von upsertRow gelesenen Werte ins Objekt ein.
func (r *repo[T]) adopt(h Handle, rv reflect.Value, raws []any) error {
	for i, f := range r.m.sqlc.returned {
		target := rv.FieldByIndex(f.index)
		if f.version {
			v, _ := rawInt(raws[i])
			setVersion(h, target, v)
			continue
		}
		if err := decodeField(h.db(), f, cellRef{}, target, raws[i]); err != nil {
			return err
		}
	}
	return nil
}

// blankOnInsert liefert die leeren Felder, die erst prepareWrite füllt.
func (r *repo[T]) blankOnInsert(rv reflect.Value) []*field {
	var blank []*field
	for _, f := range r.m.sqlc.onInsert {
		fv := rv.FieldByIndex(f.index)
		if f.autoCreate && fv.Interface().(timeValue).IsZero() || !f.autoCreate && fv.IsZero() {
			blank = append(blank, f)
		}
	}
	return blank
}

// existingValues sind die Werte für eine schon vorhandene Zeile: ohne Vorgaben.
func (r *repo[T]) existingValues(vals []any, blank []*field) ([]any, error) {
	if len(blank) == 0 {
		return vals, nil
	}
	out := slices.Clone(vals)
	for _, f := range blank {
		v, err := encodeField(r.h.db(), f, cellRef{}, reflect.Zero(f.goType))
		if err != nil {
			return nil, err
		}
		out[slices.Index(r.m.fields, f)] = v
	}
	return out, nil
}

func (r *repo[T]) Upsert(ctx context.Context, e *T) error {
	tenant, geo, err := r.scope(ctx)
	if err != nil {
		return err
	}
	return r.holdingRefs(ctx, reflect.ValueOf(e).Elem(), r.m.fields, func(r *repo[T]) error {
		return r.upsert(ctx, e, tenant, geo)
	})
}

func (r *repo[T]) upsert(ctx context.Context, e *T, tenant ID, geo string) (err error) {
	rv := reflect.ValueOf(e).Elem()
	blank := r.blankOnInsert(rv)
	vals, err := r.prepareWrite(ctx, e, tenant, geo)
	// Vorgaben behält nur eine angelegte Zeile: ein neuer Versuch muss die Felder wieder leer sehen.
	undo := func() {
		for _, f := range blank {
			rv.FieldByIndex(f.index).SetZero()
		}
	}
	afterRollback(r.h, undo)
	defer func() {
		if err != nil {
			undo()
		}
	}()
	if err != nil {
		return err
	}
	if err := r.checkUniques(ctx, e, tenant); err != nil {
		return err
	}
	current, err := r.existingValues(vals, blank)
	if err != nil {
		return err
	}
	d := r.h.db()
	switch {
	case r.m.opts.verified:
		return r.upsertSealed(ctx, rv, tenant, vals, current)
	case d.geoEngine(r.m) && r.m.sqlc.upsertUpdate != "":
		return r.upsertMoved(ctx, rv, tenant, vals, current)
	}
	return r.upsertNative(ctx, rv, vals, current)
}

func (r *repo[T]) upsertNative(ctx context.Context, rv reflect.Value, vals, current []any) error {
	args := slices.Clip(vals)
	for _, i := range r.m.sqlc.upsertArgs {
		args = append(args, current[i])
	}
	upsert := func() error {
		hit, err := r.upsertRow(ctx, r.h, rv, r.m.sqlc.upsert, args)
		if err == nil && !hit {
			return fmt.Errorf("%w: %s(%s)", ErrUniqueConflict, r.m.name, r.m.pk.name)
		}
		return err
	}
	if r.h.inTx() {
		return upsert() // eine abgebrochene Tx wiederholt nur d.Tx als Ganzes
	}
	return retryConflicts(ctx, upsert)
}

// upsertMoved: erst UPDATE nach pk (findet den Datensatz in JEDER Region — ein
// ON CONFLICT träfe nur das Context-Geo und legte einen umgezogenen Datensatz
// doppelt an), bei 0 Zeilen INSERT.
func (r *repo[T]) upsertMoved(ctx context.Context, rv reflect.Value, tenant ID, vals, current []any) error {
	m := r.m
	uvals := make([]any, 0, len(m.updateFields)+2)
	for _, f := range m.updateFields {
		if !f.version { // zählt die Datenbank
			uvals = append(uvals, current[slices.Index(m.fields, f)])
		}
	}
	for _, f := range m.updateLookups {
		uvals = append(uvals, current[len(m.fields)+slices.Index(m.lookups, f)])
	}
	uvals = append(uvals, rv.FieldByIndex(m.pk.index).Interface().(ID).String())
	if m.tenanted() {
		uvals = append(uvals, tenant.String())
	}
	upd, uvals := r.h.db().scopeToHome(ctx, m, m.sqlc.upsertUpdate, uvals)
	return inTransaction(ctx, r.h, func(h Handle) error {
		if hit, err := r.upsertRow(ctx, h, rv, upd, uvals); err != nil || hit {
			return err
		}
		_, err := h.q().ExecContext(ctx, m.sqlc.insert, vals...)
		return constraintErr(err, ErrInvalidReference)
	})
}

func (r *repo[T]) Delete(ctx context.Context, id ID) error {
	tenant, err := r.writeScope(ctx)
	if err != nil {
		return err
	}
	d := r.h.db()
	if !r.m.sealedRefs && (!d.geoEngine(r.m) || len(r.m.referencedBy) == 0) {
		return r.deleteOne(ctx, r.h, id, tenant)
	}
	return allOrNothing(ctx, r.h, func(h Handle) error {
		// Nur was der Aufruf wirklich löscht, darf Verweise verlieren. Die Sperre
		// hält bis zum Ende neue Verweise fern.
		where, args := d.pkScope(ctx, r.m, id.String(), tenant)
		locked, err := d.lockRows(ctx, h, r.m, where, args)
		if err != nil {
			return err
		}
		if len(locked) == 0 {
			return ErrNotFound
		}
		return r.deleteOne(ctx, h, id, tenant)
	})
}

// deleteOne löscht eine Zeile samt den ondelete-Regeln, die ORM++ selbst durchsetzt.
func (r *repo[T]) deleteOne(ctx context.Context, h Handle, id ID, tenant ID) error {
	d := r.h.db()
	args := []any{id.String()}
	if r.m.tenanted() {
		args = append(args, tenant.String())
	}
	deleteSQL, args := d.scopeToHome(ctx, r.m, r.m.sqlc.deleteByPK, args)
	ids := []string{id.String()}
	// Der FK verhindert es auch; die Vorprüfung nennt das verweisende Feld.
	if err := d.checkRestrict(ctx, h, r.m, ids, tenant); err != nil {
		return err
	}
	if r.m.sealedRefs {
		if err := d.releaseSealedRefs(ctx, h, r.m, ids, tenant); err != nil {
			return err
		}
	}
	res, err := h.q().ExecContext(ctx, deleteSQL, args...)
	if err != nil {
		return constraintErr(err, ErrReferenceInUse)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return d.emulateOnDelete(ctx, h, r.m, ids, tenant)
}

// idChunk begrenzt die Platzhalter je Anweisung (SQLite 32766, PG 65535).
const idChunk = 500

// inIDs liefert "IN (?, …)" samt Argumenten, in Stapeln von idChunk IDs.
func inIDs(ids []string) iter.Seq2[string, []any] {
	return func(yield func(string, []any) bool) {
		for part := range slices.Chunk(ids, idChunk) {
			args := make([]any, len(part))
			for i, id := range part {
				args[i] = id
			}
			ph := strings.TrimSuffix(strings.Repeat("?, ", len(part)), ", ")
			if !yield(" IN ("+ph+")", args) {
				return
			}
		}
	}
}

// checkRestrict scheitert, wenn eine Zeile mit ondelete=restrict auf eine der
// IDs zeigt. Referenzen anderer Tenants zählen nicht: sonst verriete der
// Fehler, dass eine fremde ID existiert. Ohne Tenant (TenantFree-Model als
// Ausgangspunkt) zählen alle.
func (d *DB) checkRestrict(ctx context.Context, h Handle, m *model, ids []string, tenant ID) error {
	for _, by := range m.referencedBy {
		for _, f := range by.fields {
			if f.ref != m || f.refOn != odRestrict {
				continue
			}
			for in, args := range inIDs(ids) {
				query, args := d.childScope(ctx, by, f.restrictSQL+in, args, tenant)
				var one int
				err := h.q().QueryRowContext(ctx, query+" LIMIT 1", args...).Scan(&one)
				if err == nil {
					return fmt.Errorf("%w: %s.%s", ErrReferenceInUse, by.name, f.name)
				}
				if err != sql.ErrNoRows {
					return err
				}
			}
		}
	}
	return nil
}

// emulateOnDelete zieht setnull und cascade für Referenzen nach, die auf
// partitionierten Zieltabellen keinen nativen FK haben. Wo es ihn doch gibt
// (SQLite, kollabierte Backends), sind die Kinder schon behandelt und die
// Emulation findet nichts mehr vor.
func (d *DB) emulateOnDelete(ctx context.Context, h Handle, m *model, ids []string, tenant ID) error {
	if !d.geoEngine(m) {
		return nil
	}
	for _, by := range m.referencedBy {
		for _, f := range by.fields {
			if f.ref != m || f.refOn == odRestrict {
				continue
			}
			// Vor dem Löschen ist schon geprüft; hier folgen neu dazugekommene
			// Zeilen. Ungültige leert die Anweisung darunter ohne neuen Hash.
			if f.refOn == odSetNull && by.opts.verified {
				if err := d.nullSealed(ctx, h, by, f, ids, tenant, func(*sealedRow) bool { return true }); err != nil {
					return err
				}
			}
			for in, args := range inIDs(ids) {
				if f.refOn == odCascade {
					if err := d.cascadeChildren(ctx, h, by, f, in, args, tenant); err != nil {
						return err
					}
					continue
				}
				query, args := d.childScope(ctx, by, fmt.Sprintf(
					"UPDATE %q SET %q = NULL WHERE %q", by.table, f.column, f.column)+in, args, tenant)
				if _, err := h.q().ExecContext(ctx, query, args...); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// cascadeChildren löscht die Kinder der gelöschten Zeilen samt deren
// Abhängigen; restrict eine Ebene tiefer hält die Kaskade auf, wie nativ.
// tenant ist der Mandant der gelöschten Zeilen.
func (d *DB) cascadeChildren(ctx context.Context, h Handle, by *model, f *field, in string, args []any, tenant ID) error {
	where, args := d.childScope(ctx, by, fmt.Sprintf(" WHERE %q", f.column)+in, args, tenant)
	children, err := d.lockOwned(ctx, h, by, where, args)
	if err != nil || len(children) == 0 {
		return err
	}
	// Ab hier zählt je Kind dessen Mandant: Ein Ziel ohne Mandant hat Kinder vieler.
	for _, rows := range children {
		if err := d.checkRestrict(ctx, h, by, rows.ids, rows.owner); err != nil {
			return err
		}
	}
	if _, err := h.q().ExecContext(ctx, fmt.Sprintf("DELETE FROM %q", by.table)+where, args...); err != nil {
		return constraintErr(err, ErrReferenceInUse)
	}
	for _, rows := range children {
		if err := d.emulateOnDelete(ctx, h, by, rows.ids, rows.owner); err != nil {
			return err
		}
	}
	return nil
}

func queryStrings(ctx context.Context, q queryer, query string, args []any) ([]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// SetGeo verlegt einen einzelnen Datensatz in eine andere Region
// (engine-geführt, tenant-gescoped):
//
//   - GeoScoped: die Heimatregion, ohne Replikate — Replikat-Optionen
//     lehnt der Aufruf ab, dafür ist GeoFlexible da.
//   - GeoFlexible: Heimatregion und Replikat-Liste.
//   - EventSourced: das ganze Aggregat — Event-Log, Archiv und
//     Read-Model ziehen gemeinsam um, damit das Geo-Pinning stimmig
//     bleibt.
//
// Auf partitionierten Backends wandern die Zeilen dabei physisch in die
// Partition der Zielregion; auf kollabierten Backends bleibt es beim
// Spaltenwert. GeoGlobal-Modelle sind per Definition überall — für sie
// gibt es nichts zu verlegen.
func (r *repo[T]) SetGeo(ctx context.Context, id ID, home string, opts ...GeoOption) error {
	d := r.h.db()
	if r.m == nil {
		return fmt.Errorf("orm: Model %T ist nicht registriert", *new(T))
	}
	if r.m.opts.geoMode == geoGlobal {
		return fmt.Errorf("orm: %s ist GeoGlobal — in allen Regionen vorhanden, SetGeo greift nicht", r.m.name)
	}
	if r.m.opts.geoMode != geoFlexible && len(opts) > 0 {
		return fmt.Errorf("orm: %s ist nicht GeoFlexible — Replikate brauchen orm.GeoFlexible()", r.m.name)
	}
	var tenant ID
	if r.m.tenanted() {
		t, ok := tenantFrom(ctx)
		if !ok {
			return ErrNoTenant
		}
		if err := d.tenants.verify(ctx, t); err != nil {
			return err
		}
		tenant = t
	}
	if !d.validGeo(home) {
		return fmt.Errorf("%w: %q", ErrRegionNotActive, home)
	}

	sets := []string{`"geo" = ?`}
	args := []any{home}
	if r.m.opts.geoMode == geoFlexible {
		g := geoScope{home: home}
		for _, o := range opts {
			o(&g)
		}
		reps, err := d.replicasJSON(g)
		if err != nil {
			return err
		}
		sets = append(sets, `"geo_replicas" = ?`)
		args = append(args, reps)
	}

	f := geoFilter{cond: fmt.Sprintf("%q = ?", r.m.pkColumn()), args: []any{id.String()}}
	if r.m.tenanted() {
		f.cond += ` AND "tenant_id" = ?`
		f.args = append(f.args, tenant.String())
	}
	ef := geoFilter{cond: `"aggregate_id" = ?`, args: []any{id.String()}}
	if r.m.tenanted() {
		ef.cond += ` AND "tenant_id" = ?`
		ef.args = append(ef.args, tenant.String())
	}
	if err := d.checkSetGeo(ctx, r.h.q(), r.m, f, ef, home); err != nil {
		return err
	}
	// Beim Aggregat zuerst der Event-Log: er trägt die Heimatregion, an der
	// das Geo-Pinning hängt. Der Filter greift dort auf aggregate_id.
	// Ob das Aggregat existiert, entscheidet der Log — nicht das
	// Read-Model, das der Projektion hinterherhinken darf.
	if r.m.kind == kindEventSourced {
		var events int64
		if err := r.h.q().QueryRowContext(ctx, fmt.Sprintf(
			`SELECT (SELECT COUNT(*) FROM %q WHERE %s) + (SELECT COUNT(*) FROM %q WHERE %s)`,
			esEventsTable(r.m), ef.cond, esArchiveTable(r.m), ef.cond),
			append(append([]any{}, ef.args...), ef.args...)...).Scan(&events); err != nil {
			return err
		}
		if events == 0 {
			return ErrNotFound
		}
		if err := d.moveHistory(ctx, r.h, r.m, ef, home); err != nil {
			return err
		}
	}

	var updated int64
	update := func(q queryer) error {
		res, err := q.ExecContext(ctx, fmt.Sprintf("UPDATE %q SET %s WHERE %s",
			r.m.table, strings.Join(sets, ", "), f.cond), append(args, f.args...)...)
		if err == nil {
			updated, err = res.RowsAffected()
		}
		return err
	}
	if r.m.kind == kindEventSourced {
		return d.replaceAtTarget(ctx, r.h, r.m, r.m.table, []string{"id"}, f, home, update)
	}
	if err := update(r.h.q()); err != nil {
		return err
	}
	if updated == 0 {
		return ErrNotFound
	}
	return nil
}

// replicasJSON validiert und serialisiert die Replikat-Liste eines
// GeoFlexible-Datensatzes ("*" = ReplicateAll).
func (d *DB) replicasJSON(g geoScope) (string, error) {
	if g.replicateAll {
		return `["*"]`, nil
	}
	for _, r := range g.replicateTo {
		if !d.validGeo(r) {
			return "", fmt.Errorf("%w: %q", ErrRegionNotActive, r)
		}
	}
	b, err := json.Marshal(append([]string{}, g.replicateTo...))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (r *repo[T]) Query(ctx context.Context) QueryBuilder[T] {
	return &queryBuilder[T]{r: r, ctx: ctx}
}

// --- Hilfen ---

type timeValue interface{ IsZero() bool }

func nowValue() reflect.Value {
	return reflect.ValueOf(nowUTC())
}

func checkEnum(m *model, f *field, fv reflect.Value) error {
	if len(f.enum) == 0 {
		return nil
	}
	v := fv
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	s := v.String()
	for _, allowed := range f.enum {
		if s == allowed {
			return nil
		}
	}
	hint := ""
	if s == "" {
		hint = " — ohne Wert braucht es ein Zeiger-Feld mit nil oder default=…"
	}
	return fmt.Errorf("%w: %s.%s = %q (erlaubt: %s)%s", ErrInvalidValue, m.name, f.name, s, strings.Join(f.enum, "|"), hint)
}

func insertSQL(table string, cols []string) string {
	ph := make([]string, len(cols))
	for i := range ph {
		ph[i] = "?"
	}
	return fmt.Sprintf("INSERT INTO %q (%s) VALUES (%s)", table, quoteAll(cols...), strings.Join(ph, ", "))
}

func selectList(m *model) string {
	if m.sqlc.selectList != "" {
		return m.sqlc.selectList
	}
	// Fallback vor resolve (interne Pfade, Scratch-Pläne).
	cols := make([]string, len(m.fields))
	for i, f := range m.fields {
		cols[i] = f.column
	}
	if m.kind == kindEventSourced {
		cols = append(cols, "id", "aggregate_seq")
	}
	return quoteAll(cols...)
}
