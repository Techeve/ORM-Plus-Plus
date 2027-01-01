package orm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
)

const geoReplicasColumn = `geo_replicas TEXT NOT NULL DEFAULT '[]'`

// applySchema legt fehlende Tabellen an und ergänzt fehlende Spalten
// (additiver Diff). Nicht-additive Änderungen sind Sache der
// Migrations-Zustandsmaschine (Phase 3).
func (d *DB) applySchema(ctx context.Context) error {
	models, err := d.reg.sortedByDeps()
	if err != nil {
		return err
	}
	for _, m := range models {
		existing, err := d.dial.tableColumns(d.q(), m.table)
		if err != nil {
			return fmt.Errorf("orm: Schema von %s lesen: %w", m.table, err)
		}
		if len(existing) == 0 {
			if m.opts.verified {
				// Vor dem Anlegen: eine neue Tabelle hat keine unversiegelten Zeilen.
				if err := d.markSealed(ctx, m); err != nil {
					return err
				}
			}
			for _, stmt := range createTableSQL(d, m) {
				if err := d.execDDL(ctx, d.q(), stmt); err != nil {
					return fmt.Errorf("orm: %s anlegen: %w (%s)", m.table, err, stmt)
				}
			}
		} else {
			have := map[string]bool{}
			for _, c := range existing {
				have[c] = true
			}
			for _, f := range m.fields {
				if !have[f.column] {
					if f.encrypted {
						// Vor dem ALTER: nach einem Abbruch gälte die Tabelle sonst als gefüllt.
						if err := d.reopenFill(ctx, m, f); err != nil {
							return err
						}
					}
					ddl := columnDDL(d.dial, f, false)
					if m.kind == kindEventSourced {
						ddl = esColumnDDL(d.dial, f)
					}
					stmt := fmt.Sprintf("ALTER TABLE %q ADD COLUMN %s", m.table, ddl)
					if err := d.execDDL(ctx, d.q(), stmt); err != nil {
						return fmt.Errorf("orm: Spalte %s.%s ergänzen: %w", m.table, f.column, err)
					}
				}
			}
			if m.opts.verified && !have[rowMACColumn] {
				stmt := fmt.Sprintf("ALTER TABLE %q ADD COLUMN %q %s", m.table, rowMACColumn, d.dial.columnType(kBlob))
				if err := d.execDDL(ctx, d.q(), stmt); err != nil {
					return fmt.Errorf("orm: Spalte %s.%s ergänzen: %w", m.table, rowMACColumn, err)
				}
			}
			if m.kind == kindCRUD && m.opts.geoMode == geoFlexible && !have["geo_replicas"] {
				stmt := fmt.Sprintf("ALTER TABLE %q ADD COLUMN %s", m.table, geoReplicasColumn)
				if err := d.execDDL(ctx, d.q(), stmt); err != nil {
					return fmt.Errorf("orm: Spalte %s.geo_replicas ergänzen: %w", m.table, err)
				}
			}
			// Nachträglich deklarierte lookup-Felder: Index-Spalte (nullable — Bestandszeilen
			// füllt lookup_fill.go) additiv nachziehen; den Index legt addMissingIndexes an.
			for _, f := range m.fields {
				if !f.lookup {
					continue
				}
				lc := f.lookupColumn()
				if !have[lc] {
					// Vor dem ALTER: nach einem Abbruch gälte die Tabelle sonst als vollständig.
					if err := d.reopenLookupFill(ctx, m); err != nil {
						return err
					}
					stmt := fmt.Sprintf("ALTER TABLE %q ADD COLUMN %q %s", m.table, lc, d.dial.columnType(kBlob))
					if err := d.execDDL(ctx, d.q(), stmt); err != nil {
						return fmt.Errorf("orm: Lookup-Spalte %s.%s ergänzen: %w", m.table, lc, err)
					}
				}
			}
		}
		if m.kind == kindEventSourced {
			if err := d.ensureESTables(ctx, m); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkNewEnumColumns: eine neue Pflichtspalte ohne default trüge in den vorhandenen
// Zeilen "", was ihr CHECK ablehnt. Gemeldet vor der ersten Änderung.
func (d *DB) checkNewEnumColumns(ctx context.Context) error {
	for _, m := range d.reg.ordered {
		for _, f := range m.fields {
			if !f.notNull || f.hasDefault || len(f.enum) == 0 || slices.Contains(f.enum, "") {
				continue
			}
			missing, err := d.columnMissingWithRows(ctx, m.table, f.column)
			if err != nil {
				return fmt.Errorf("orm: Schema von %s lesen: %w", m.table, err)
			}
			if missing {
				return fmt.Errorf("orm: %s.%s: die Tabelle %s hat Zeilen, die neue enum-Spalte aber keinen Wert dafür — "+
					`default=… setzen, "" in enum aufnehmen oder ein Zeiger-Feld nehmen`, m.name, f.name, m.table)
			}
		}
	}
	return nil
}

func (d *DB) columnMissingWithRows(ctx context.Context, table, column string) (bool, error) {
	cols, err := d.dial.tableColumns(d.q(), table)
	if err != nil || len(cols) == 0 || slices.Contains(cols, column) {
		return false, err
	}
	var one int
	err = d.q().QueryRowContext(ctx, fmt.Sprintf("SELECT 1 FROM %q LIMIT 1", table)).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// physicallyPartitioned: wie partModel, nur nach der Bestands-Tabelle statt der Deklaration.
func (d *DB) physicallyPartitioned(m *model) (bool, error) {
	if !d.geoPartitioned() {
		return d.partModel(m), nil
	}
	kind, err := d.dial.tableKind(d.q(), m.table)
	if err != nil {
		return false, fmt.Errorf("orm: Ablage von %s lesen: %w", m.table, err)
	}
	return kind == 'p' || kind == 0 && d.partModel(m), nil
}

// ensureESTables legt Event-Log (partitioniert, wo nativ), Archiv- und
// Snapshot-Tabelle eines ES-Models an. Neue Regionen ergänzen ihre
// Partition additiv bei jedem Migrate.
func (d *DB) ensureESTables(ctx context.Context, m *model) error {
	regions := d.regionPlacements()
	for table, stmts := range map[string][]string{
		esEventsTable(m):  esEventsSQL(d.dial, m, regions),
		esArchiveTable(m): esArchiveSQL(d, m),
		esSnapsTable(m):   esSnapshotsSQL(d, m),
	} {
		existing, err := d.dial.tableColumns(d.q(), table)
		if err != nil {
			return fmt.Errorf("orm: Schema von %s lesen: %w", table, err)
		}
		if len(existing) > 0 {
			continue
		}
		for _, stmt := range stmts {
			if err := d.execDDL(ctx, d.q(), stmt); err != nil {
				return fmt.Errorf("orm: %s anlegen: %w (%s)", table, err, stmt)
			}
		}
	}
	// Bestands-Snapshots aus Ständen vor der Geo-Residenz: geo-Spalte
	// additiv ergänzen und aus dem Event-Log des Aggregats füllen —
	// der Snapshot residiert wie sein Aggregat.
	if err := d.ensureSnapshotGeo(ctx, m); err != nil {
		return err
	}
	// Ebenso Read-Models: Die Spalte kommt auch ohne neue Schema-Version.
	if err := d.ensureReadModelReplicas(ctx, m); err != nil {
		return err
	}
	// Nachträglich deklarierte Regionen zieht reconcileGeoPartitions bei
	// jedem Migrate nach — hier entstehen nur die Partitionen der bereits
	// bekannten Topologie, gleich mit der frisch angelegten Tabelle.
	return nil
}

func (d *DB) ensureSnapshotGeo(ctx context.Context, m *model) error {
	sn := esSnapsTable(m)
	cols, err := d.dial.tableColumns(d.q(), sn)
	if err != nil {
		return err
	}
	for _, c := range cols {
		if c == "geo" {
			return nil
		}
	}
	stmts := []string{
		fmt.Sprintf(`ALTER TABLE %q ADD COLUMN "geo" TEXT NOT NULL DEFAULT 'local'`, sn),
		fmt.Sprintf(`UPDATE %q SET "geo" = COALESCE(
			(SELECT e."geo" FROM %q e WHERE e."aggregate_id" = %q."aggregate_id" LIMIT 1), 'local')`,
			sn, esEventsTable(m), sn),
	}
	for _, s := range stmts {
		if err := d.execDDL(ctx, d.q(), s); err != nil {
			return fmt.Errorf("orm: %s um geo ergänzen: %w", sn, err)
		}
	}
	return nil
}

func (d *DB) ensureReadModelReplicas(ctx context.Context, m *model) error {
	if m.opts.geoMode != geoFlexible {
		return nil
	}
	cols, err := d.dial.tableColumns(d.q(), m.table)
	if err != nil || len(cols) == 0 || slices.Contains(cols, "geo_replicas") {
		return err
	}
	stmt := fmt.Sprintf("ALTER TABLE %q ADD COLUMN %s", m.table, geoReplicasColumn)
	if err := d.execDDL(ctx, d.q(), stmt); err != nil {
		return fmt.Errorf("orm: Spalte %s.geo_replicas ergänzen: %w", m.table, err)
	}
	return nil
}

// createTableSQL erzeugt CREATE TABLE + Indizes für ein Model. Bei aktiver
// Geo-Partitionierung (PG/YB + Topologie) entsteht die Tabelle als
// PARTITION BY LIST (geo) mit einer Partition je Region (samt Placement)
// plus DEFAULT-Partition — der PK muss dann den Partitionsschlüssel
// enthalten. FKs, deren ZIEL partitioniert ist, sind nicht darstellbar
// (Unique auf dem Ziel müsste geo enthalten) — dort prüft die Engine
// (checkRef, ondelete-Emulation), wie bei ES-Read-Models schon immer.
func createTableSQL(d *DB, m *model) []string { return tableSQL(d, m, nil) }

// tableSQL ist createTableSQL für einen Umbau: keepFK nennt die Spalten, die
// wieder einen Fremdschlüssel bekommen (nil = alle).
func tableSQL(d *DB, m *model, keepFK func(column string) bool) []string {
	dial := d.dial
	if m.kind == kindEventSourced {
		return esReadModelSQL(d, m)
	}
	part := d.partModel(m)
	var cols []string
	var constraints []string

	for _, f := range m.fields {
		ddl := columnDDL(dial, f, true)
		if part && f.pk {
			// PK wandert in den Table-Constraint (pk, geo) — Partitions-
			// Anforderung: der Schlüssel muss den Partitionsschlüssel enthalten.
			ddl = fmt.Sprintf("%q %s NOT NULL", f.column, dial.columnType(colKindOf(f)))
		}
		cols = append(cols, ddl)
	}
	for _, f := range m.fields {
		if f.lookup {
			// Blind-Index-Spalte (nullable: leerer Klartext → NULL).
			cols = append(cols, fmt.Sprintf("%q %s", f.lookupColumn(), dial.columnType(kBlob)))
		}
	}
	if m.opts.verified {
		cols = append(cols, fmt.Sprintf("%q %s", rowMACColumn, dial.columnType(kBlob)))
	}
	if m.tenanted() {
		// FK von partitionierter Tabelle auf normale Tabelle ist erlaubt —
		// der Tenant-FK bleibt in beiden Formen erhalten.
		cols = append(cols, `tenant_id TEXT NOT NULL`+tenantReference)
	}
	cols = append(cols, `geo TEXT NOT NULL DEFAULT 'local'`)
	if m.opts.geoMode == geoFlexible {
		// Vermerkte Regionen je Datensatz (JSON-Liste, "*" = ReplicateAll).
		cols = append(cols, geoReplicasColumn)
	}
	if part {
		constraints = append(constraints, fmt.Sprintf("PRIMARY KEY (%s)", quoteAll(m.pk.column, "geo")))
	}

	for _, f := range d.foreignKeyFields(m, keepFK) {
		constraints = append(constraints, foreignKeyClause(f))
	}

	create := fmt.Sprintf("CREATE TABLE %q (\n  %s\n)", m.table,
		strings.Join(append(cols, constraints...), ",\n  "))
	if part {
		create += dial.partitionClause()
	}
	return d.withIndexes(m, create, part)
}

const tenantReference = ` REFERENCES ormpp_tenants (tenant_id)`

// foreignKeyFields: die Verweise, für die die Tabelle eines CRUD-Models einen
// Fremdschlüssel trägt. Keiner auf ES-Read-Models (rebuildbare Artefakte) und
// keiner auf partitionierte Ziele — Prüfung dort engine-seitig.
func (d *DB) foreignKeyFields(m *model, keepFK func(column string) bool) []*field {
	var out []*field
	for _, f := range m.fields {
		if f.ref != nil && f.ref.kind != kindEventSourced && !d.partModel(f.ref) && (keepFK == nil || keepFK(f.column)) {
			out = append(out, f)
		}
	}
	return out
}

func foreignKeyClause(f *field) string {
	return fmt.Sprintf("FOREIGN KEY (%q) REFERENCES %q (%q) ON DELETE %s",
		f.column, f.ref.table, f.ref.pkColumn(), f.refOn.sql())
}

// withIndexes hängt an CREATE TABLE die Indizes und dann die Partitionen:
// jede übernimmt die Indizes beim Anlegen, in ihrer Region.
func (d *DB) withIndexes(m *model, create string, part bool) []string {
	stmts := append([]string{create}, createIndexSQL(d.dial, modelIndexes(m, part))...)
	if part {
		stmts = append(stmts, d.dial.partitionSQL(m.table, d.regionPlacements())...)
	}
	return stmts
}

// addMissingIndexes legt fehlende eindeutige Indizes an: die Regel gilt, bevor
// Migrate endet. Erst nach dem Backfill: ein neues unique-Feld trägt vorher in
// allen Zeilen denselben Leerwert. Alles andere holt der Abgleich nach.
func (d *DB) addMissingIndexes(ctx context.Context) error {
	have, err := d.dial.indexes(d.q())
	if err != nil {
		return err
	}
	want, err := d.wantedIndexes()
	if err != nil {
		return err
	}
	var todo []indexSpec
	for _, s := range want {
		if s = s.besides(have); s.unique && !have[s.name].enforces(s) {
			todo = append(todo, s)
		}
	}
	earlier, err := d.declaredEarlier(ctx)
	if err != nil {
		return err
	}
	for _, s := range newNamesFirst(todo, have) {
		if err := d.addIndex(ctx, s, s.contested && earlier(s)); err != nil {
			return err
		}
	}
	return nil
}

// addIndex: tolerated heißt, Dubletten in vorhandenen Daten meldet der Abgleich,
// statt den Start aufzuhalten. Das gilt für Regeln, die sich einen Namen teilen
// und schon früher deklariert waren: Sie galten bisher nicht alle.
func (d *DB) addIndex(ctx context.Context, s indexSpec, tolerated bool) error {
	err := constraintErr(d.dial.swapIndex(ctx, d, s), ErrInvalidReference)
	if err == nil || tolerated && errors.Is(err, ErrUniqueConflict) {
		return nil
	}
	if entryTooLarge(err) {
		return d.tooLongValues(ctx, s, err)
	}
	return fmt.Errorf("orm: Index auf %s ergänzen: %w (%s)", s.table, err, s.createSQL(d.dial))
}

// esReadModelSQL erzeugt das Read-Model eines ES-Models: implizite "id" als
// PK, die Struct-Spalten ohne NOT-NULL/CHECK (Validierung ist Sache von
// Apply — die Zeile ist ein Projektions-Artefakt), plus aggregate_seq.
func esReadModelSQL(d *DB, m *model) []string {
	dial := d.dial
	part := d.partModel(m)
	pkCol := `"id" TEXT PRIMARY KEY`
	if part {
		pkCol = `"id" TEXT NOT NULL`
	}
	cols := []string{pkCol}
	for _, f := range m.fields {
		cols = append(cols, esColumnDDL(dial, f))
	}
	if m.tenanted() {
		cols = append(cols, `tenant_id TEXT NOT NULL`+tenantReference)
	}
	cols = append(cols,
		`geo TEXT NOT NULL DEFAULT 'local'`,
		fmt.Sprintf(`"aggregate_seq" %s NOT NULL DEFAULT 0`, dial.columnType(kInt)))
	if m.opts.geoMode == geoFlexible {
		cols = append(cols, geoReplicasColumn)
	}
	create := fmt.Sprintf("CREATE TABLE %q (\n  %s\n)", m.table, strings.Join(cols, ",\n  "))
	if part {
		create = fmt.Sprintf("CREATE TABLE %q (\n  %s,\n  PRIMARY KEY (%s)\n)%s",
			m.table, strings.Join(cols, ",\n  "), quoteAll("id", "geo"), dial.partitionClause())
	}
	return d.withIndexes(m, create, part)
}

func esColumnDDL(dial dialect, f *field) string {
	return fmt.Sprintf("%q %s", f.column, dial.columnType(colKindOf(f)))
}

// esEventsSQL erzeugt den Append-only-Event-Log eines ES-Models. Auf
// PG/YB nativ PARTITION BY LIST (geo) — der PK muss dort den Partition-Key
// enthalten; die globale Eindeutigkeit von (aggregate_id, aggregate_seq)
// sichert das Aggregat-Geo-Pinning (ein Aggregat lebt in genau einer Region).
func esEventsSQL(dial dialect, m *model, regions []regionPlacement) []string {
	t := esEventsTable(m)
	intT := dial.columnType(kInt)
	tenantCol := ""
	if m.tenanted() {
		tenantCol = "\n  \"tenant_id\" TEXT NOT NULL,"
	}
	pk := `"aggregate_id", "aggregate_seq"`
	part := dial.partitionClause()
	if part != "" {
		pk += `, "geo"`
	}
	stmts := []string{fmt.Sprintf(`CREATE TABLE %q (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" %s NOT NULL,%s
  "geo" TEXT NOT NULL,
  "seq" %s NOT NULL,
  "event_id" TEXT NOT NULL,
  "occurred_at" TEXT NOT NULL,
  "type_id" %s NOT NULL,
  "data" TEXT NOT NULL,
  PRIMARY KEY (%s)
)%s`, t, intT, tenantCol, intT, intT, pk, part)}
	stmts = append(stmts, eventIndexes(m)[0].createSQL(dial))
	return append(stmts, dial.partitionSQL(t, regions)...)
}

// esArchiveSQL erzeugt die Archiv-Nebentabelle: gleiche Spalten wie der
// Hot-Log, SQL-abfragbar (Reads laufen transparent als UNION über
// Hot + Archiv). Bei aktiver Geo-Partitionierung ebenfalls partitioniert —
// archivierte Events sind dieselben Tenant-Daten und residieren gleich.
func esArchiveSQL(d *DB, m *model) []string {
	dial := d.dial
	t := esArchiveTable(m)
	intT := dial.columnType(kInt)
	tenantCol := ""
	if m.tenanted() {
		tenantCol = "\n  \"tenant_id\" TEXT NOT NULL,"
	}
	pk, clause := `"aggregate_id", "aggregate_seq"`, ""
	if d.partModel(m) {
		pk += `, "geo"`
		clause = dial.partitionClause()
	}
	stmts := []string{fmt.Sprintf(`CREATE TABLE %q (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" %s NOT NULL,%s
  "geo" TEXT NOT NULL,
  "seq" %s NOT NULL,
  "event_id" TEXT NOT NULL,
  "occurred_at" TEXT NOT NULL,
  "type_id" %s NOT NULL,
  "data" TEXT NOT NULL,
  PRIMARY KEY (%s)
)%s`, t, intT, tenantCol, intT, intT, pk, clause)}
	stmts = append(stmts, eventIndexes(m)[1].createSQL(dial))
	if d.partModel(m) {
		stmts = append(stmts, dial.partitionSQL(t, d.regionPlacements())...)
	}
	return stmts
}

// esSnapshotsSQL erzeugt die Snapshot-Tabelle eines ES-Models. Nicht
// append-only: KeepLast-Politik löscht ältere Stände. Trägt seit der
// Geo-Residenz eine geo-Spalte — der Snapshot ist derselbe Zustand wie
// das Read-Model und muss gleich residieren.
func esSnapshotsSQL(d *DB, m *model) []string {
	dial := d.dial
	t := esSnapsTable(m)
	tenantCol := ""
	if m.tenanted() {
		tenantCol = "\n  \"tenant_id\" TEXT NOT NULL,"
	}
	pk, clause := `"aggregate_id", "aggregate_seq"`, ""
	if d.partModel(m) {
		pk += `, "geo"`
		clause = dial.partitionClause()
	}
	stmts := []string{fmt.Sprintf(`CREATE TABLE %q (
  "aggregate_id" TEXT NOT NULL,
  "aggregate_seq" %s NOT NULL,%s
  "geo" TEXT NOT NULL DEFAULT 'local',
  "taken_at" TEXT NOT NULL,
  "state" %s NOT NULL,
  PRIMARY KEY (%s)
)%s`, t, dial.columnType(kInt), tenantCol, dial.columnType(kBlob), pk, clause)}
	if d.partModel(m) {
		stmts = append(stmts, dial.partitionSQL(t, d.regionPlacements())...)
	}
	return stmts
}

func quoteAll(cols ...string) string {
	q := make([]string, len(cols))
	for i, c := range cols {
		q[i] = fmt.Sprintf("%q", c)
	}
	return strings.Join(q, ", ")
}

// columnDDL erzeugt die Spaltendefinition eines Feldes.
// inCreate steuert, ob PK-Klauseln erlaubt sind (ALTER ADD COLUMN kann das nicht).
func columnDDL(dial dialect, f *field, inCreate bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%q %s", f.column, dial.columnType(colKindOf(f)))
	if f.pk && inCreate {
		b.WriteString(" PRIMARY KEY")
	}
	if !f.nullable && !f.pk {
		b.WriteString(" NOT NULL")
		// ALTER ADD COLUMN mit NOT NULL braucht einen Default für die
		// Bestandszeilen. Nur wenn das Feld keinen eigenen deklariert:
		// zwei DEFAULT-Klauseln in einer Spaltendefinition sind ein
		// Syntaxfehler (PG/YB: "multiple default values specified"), und
		// der deklarierte ist ohnehin der bessere Wert.
		if !inCreate && !f.hasDefault {
			fmt.Fprintf(&b, " DEFAULT %s", zeroDefault(dial, f))
		}
	}
	if f.hasDefault {
		fmt.Fprintf(&b, " DEFAULT '%s'", strings.ReplaceAll(fmt.Sprint(defaultStored(f)), "'", "''"))
	}
	if len(f.enum) > 0 {
		quoted := make([]string, len(f.enum))
		for i, v := range f.enum {
			quoted[i] = "'" + strings.ReplaceAll(v, "'", "''") + "'"
		}
		fmt.Fprintf(&b, " CHECK (%q IN (%s))", f.column, strings.Join(quoted, ", "))
	}
	return b.String()
}

// defaultStored ist der default-Wert, wie encodeField ihn speichert: Bool etwa
// als 1 oder 0, denn die Spalte ist eine Zahl.
func defaultStored(f *field) any {
	if !f.defaultGo.IsValid() {
		return f.defaultVal
	}
	v, err := encodeField(nil, f, cellRef{}, f.defaultGo)
	if err != nil {
		return f.defaultVal
	}
	return v
}

// zeroStored ist der Zero-Value von Zeit und ID, wie encodeField ihn in einer
// Pflichtspalte speichert; sonst "".
func zeroStored(kind decKind) string {
	switch kind {
	case dID:
		return ID{}.String()
	case dTime:
		return time.Time{}.Format(timeFormat)
	}
	return ""
}

func zeroDefault(dial dialect, f *field) string {
	if s := zeroStored(f.dk); s != "" {
		return "'" + s + "'"
	}
	return dial.zeroLiteral(colKindOf(f))
}

// colKindOf klassifiziert ein Feld backend-neutral; den physischen Typ
// liefert der Dialekt (SQLite: TEXT/INTEGER/REAL/BLOB, PG: BIGINT/JSONB/BYTEA …).
func colKindOf(f *field) colKind {
	t := f.goType
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case f.encrypted:
		return kBlob // Ciphertext, unabhängig vom Go-Typ
	case f.json:
		return kJSON
	case t == idType, t == timeType:
		return kText
	case t.Kind() == reflect.String:
		return kText
	case t.Kind() == reflect.Bool:
		return kBool
	case t.Kind() >= reflect.Int && t.Kind() <= reflect.Uint64:
		return kInt
	case t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64:
		return kFloat
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		return kBlob
	default:
		return kText // komplexe Typen brauchen das json-Tag; validiert die Registry künftig strenger
	}
}
