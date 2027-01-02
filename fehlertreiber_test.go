package orm

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Ein Ersatztreiber um SQLite: Er zählt die Anweisungen eines Ablaufs und lässt
// eine davon mit einem gewählten Fehler scheitern.

// stoerung ist ein nachgestellter Fehler und wann er auftritt.
type stoerung struct {
	name       string
	err        error
	nachher    bool // die Anweisung läuft durch, erst die Antwort geht verloren
	imErgebnis bool // eine Abfrage scheitert erst nach der ersten Zeile
}

func pgStoerung(name, code, msg string) stoerung {
	return stoerung{name: name, err: &pgconn.PgError{Code: code, Message: msg}}
}

var abgerissen error = &net.OpError{Op: "read", Net: "tcp", Err: io.ErrUnexpectedEOF}

// stoerungReihum: An jeder Stelle ein Fehler, reihum ein anderer.
func stoerungReihum(stelle int) stoerung {
	reihum := []stoerung{
		{name: "Verbindungsabbruch", err: abgerissen},
		pgStoerung("Schreibkonflikt", "40001", "could not serialize access"),
		pgStoerung("Deadlock", "40P01", "deadlock detected"),
		pgStoerung("Schema unbekannt", "XX000", "catalog snapshot invalidated: MISMATCHED_SCHEMA"),
		pgStoerung("Tablet weg", "XX000", "The object does not exist: OBJECT_NOT_FOUND"),
		pgStoerung("Schemaversion", "40001", "schema version mismatch for table"),
		pgStoerung("veralteter Plan", "0A000", "cached plan must not change result type"),
		pgStoerung("veralteter Typ", "42804", "column is of type text but expression is of type bigint"),
		pgStoerung("Verbindung 08006", "08006", "connection failure"),
		pgStoerung("Server fährt herunter", "57P01", "terminating connection"),
		pgStoerung("Anweisung abgebrochen", "57014", "canceling statement due to statement timeout"),
		pgStoerung("Sperre nicht bekommen", "55P03", "canceling statement due to lock timeout"),
		{name: "Frist abgelaufen", err: context.DeadlineExceeded},
		{name: "Abbruch im Ergebnis", err: abgerissen, imErgebnis: true},
	}
	return reihum[stelle%len(reihum)]
}

// antwortVerloren gilt den Anweisungen, die schreiben: Beim Lesen macht es keinen
// Unterschied, ob nur die Antwort fehlt.
var antwortVerloren = stoerung{name: "Antwort verloren", err: abgerissen, nachher: true}

func schreibt(anweisung string) bool {
	return !strings.HasPrefix(strings.TrimSpace(anweisung), "SELECT") && anweisung != "BEGIN"
}

// stoerungenFuer: Wo geschrieben wird, kommen Abbruch und verlorene Antwort dazu.
func stoerungenFuer(stelle int, anweisung string) []stoerung {
	faelle := []stoerung{stoerungReihum(stelle)}
	if !schreibt(anweisung) {
		return faelle
	}
	return append(faelle, stoerung{name: "Verbindungsabbruch", err: abgerissen}, antwortVerloren)
}

// drehbuch zählt die Anweisungen, solange es scharf ist.
type drehbuch struct {
	mu        sync.Mutex
	scharf    bool
	zahl, bei int // bei = 0 zählt nur
	stoerung  stoerung
	getroffen string
	lauf      []string
	// wann wählt die Anweisung nach ihrem Text statt nach der Stelle.
	wann func(anweisung string) bool
}

func (b *drehbuch) scharfStellen(bei int, s stoerung) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.scharf, b.zahl, b.bei, b.stoerung, b.getroffen, b.lauf = true, 0, bei, s, "", nil
}

// entschaerfen liefert die Zahl der Anweisungen und die gestörte ("" = keine).
func (b *drehbuch) entschaerfen() (int, string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.scharf = false
	return b.zahl, b.getroffen
}

func (b *drehbuch) naechste(anweisung string) (stoerung, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.scharf {
		return stoerung{}, false
	}
	b.zahl++
	b.lauf = append(b.lauf, anweisung)
	if b.wann == nil && b.zahl != b.bei || b.wann != nil && (b.getroffen != "" || !b.wann(anweisung)) {
		return stoerung{}, false
	}
	b.getroffen = anweisung
	return b.stoerung, true
}

// stoerTreiber ist der SQLite-Treiber mit Drehbuch; er öffnet seine
// Verbindungen wie sqliteDriver, nur ohne auf die Platte zu warten.
type stoerTreiber struct {
	sqliteDriver

	buch *drehbuch
}

func (t stoerTreiber) connect() (*sql.DB, dialect, error) {
	db, err := t.oeffne("_txlock=immediate&_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)" +
		"&_pragma=busy_timeout(5000)&_pragma=synchronous(0)")
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	return db, sqliteDialect{}, nil
}

func (t stoerTreiber) connectRead() (*sql.DB, error) {
	db, err := t.oeffne("_pragma=query_only(1)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	return db, nil
}

// oeffne nimmt den registrierten Treiber, damit dessen SQL-Funktionen gelten.
func (t stoerTreiber) oeffne(params string) (*sql.DB, error) {
	probe, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	defer func() { _ = probe.Close() }()
	return sql.OpenDB(stoerAnschluss{probe.Driver(), t.dsn(params), t.buch}), nil
}

type stoerAnschluss struct {
	treiber driver.Driver
	dsn     string
	buch    *drehbuch
}

func (a stoerAnschluss) Driver() driver.Driver { return a.treiber }

func (a stoerAnschluss) Connect(context.Context) (driver.Conn, error) {
	conn, err := a.treiber.Open(a.dsn)
	if err != nil {
		return nil, err
	}
	return &stoerVerbindung{Conn: conn, buch: a.buch}, nil
}

// stoerVerbindung: Reißt sie in einer Transaktion ab oder scheitert dort ein
// Sicherungspunkt, ist die Transaktion wie auf einem Server verloren. Andere
// Fehler lassen sie offen, ein übergangener Fehler fiele so auf.
type stoerVerbindung struct {
	driver.Conn

	buch     *drehbuch
	inTx     bool
	verloren error
}

// naechste zählt die Anweisung und merkt sich, was die Transaktion verliert.
func (v *stoerVerbindung) naechste(query string) (stoerung, bool, error) {
	if v.verloren != nil {
		return stoerung{}, false, v.verloren
	}
	s, trifft := v.buch.naechste(query)
	if trifft && v.inTx && (connectionLost(s.err) || strings.Contains(query, "SAVEPOINT")) {
		v.verloren = s.err
	}
	return s, trifft, nil
}

func (v *stoerVerbindung) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s, trifft, err := v.naechste(query)
	if err != nil {
		return nil, err
	}
	if trifft && !s.nachher {
		return nil, s.err
	}
	res, err := v.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	if err == nil && trifft {
		return nil, s.err
	}
	return res, err
}

func (v *stoerVerbindung) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s, trifft, err := v.naechste(query)
	if err != nil {
		return nil, err
	}
	if trifft && !s.nachher && !s.imErgebnis {
		return nil, s.err
	}
	rows, err := v.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	switch {
	case err != nil || !trifft:
		return rows, err
	case s.imErgebnis:
		return &stoerZeilen{Rows: rows, err: s.err}, nil
	}
	// Anweisungen mit RETURNING wirken erst, wenn sie zu Ende gelesen sind.
	zeile := make([]driver.Value, len(rows.Columns()))
	for rows.Next(zeile) == nil {
	}
	_ = rows.Close()
	return nil, s.err
}

func (v *stoerVerbindung) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	v.inTx, v.verloren = false, nil
	if s, trifft := v.buch.naechste("BEGIN"); trifft {
		return nil, s.err
	}
	tx, err := v.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	v.inTx = true
	return stoerTx{tx, v}, nil
}

type stoerTx struct {
	driver.Tx

	v *stoerVerbindung
}

func (t stoerTx) Rollback() error {
	t.v.inTx, t.v.verloren = false, nil
	return t.Tx.Rollback()
}

// Commit nimmt bei einer Störung zurück, bei verlorener Antwort nicht.
func (t stoerTx) Commit() error {
	s, trifft, verloren := t.v.naechste("COMMIT")
	t.v.inTx, t.v.verloren = false, nil
	if verloren != nil {
		_ = t.Tx.Rollback()
		return verloren
	}
	switch {
	case !trifft:
		return t.Tx.Commit()
	case !s.nachher:
		_ = t.Tx.Rollback()
		return s.err
	}
	if err := t.Tx.Commit(); err != nil {
		return err
	}
	return s.err
}

type stoerZeilen struct {
	driver.Rows

	err     error
	gelesen bool
}

func (z *stoerZeilen) Next(ziel []driver.Value) error {
	if z.gelesen || z.Rows.Next(ziel) != nil {
		return z.err
	}
	z.gelesen = true
	return nil
}

// Der Ersatztreiber zählt und stört wirklich; sonst prüften die Abläufe nichts.
func TestErsatztreiberStoert(t *testing.T) {
	t.Parallel()
	buch := &drehbuch{}
	db, err := stoerTreiber{sqliteDriver{path: t.TempDir() + "/x.db"}, buch}.oeffne("")
	mussOk(t, err)
	defer func() { _ = db.Close() }()
	_, err = db.Exec(`CREATE TABLE t (x INTEGER)`)
	mussOk(t, err)
	for _, nachher := range []bool{false, true} {
		buch.scharfStellen(1, stoerung{err: abgerissen, nachher: nachher})
		_, err := db.Exec(`INSERT INTO t VALUES (1)`)
		if n, wo := buch.entschaerfen(); !errors.Is(err, io.ErrUnexpectedEOF) || n != 1 || wo == "" {
			t.Fatalf("Exec: %v, %d Anweisungen, gestört %q", err, n, wo)
		}
	}
	var n int
	mussOk(t, db.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&n))
	if n != 1 {
		t.Fatalf("Zeilen %d: nur die verlorene Antwort darf geschrieben haben", n)
	}
}

// --- Abläufe ---

// Stoerzettel ist das mandantengebundene CRUD-Model der Abläufe.
type Stoerzettel struct {
	ID   ID `orm:"pk"`
	Text string
}

// probe ist eine Datenbank eines Laufs samt Drehbuch.
type probe struct {
	db     *DB
	ctx    context.Context
	buch   *drehbuch
	datei  string
	tenant ID
}

// registriereStoerModelle: Der Reaktor vermerkt je Event eine Zeile mit eindeutigem
// Schlüssel, eine zweite Zustellung fiele auf.
func registriereStoerModelle(db *DB) {
	Register[SysConfig](db, CRUD(), TenantFree())
	Register[Stoerzettel](db, CRUD())
	Register[Ticket](db, EventSourced(), ticketEvents())
	OnEvent[Ticket](db, "*", func(ctx context.Context, ce CloudEvent, tx Tx) error {
		return Repo[SysConfig](tx).Insert(ctx, &SysConfig{Key: ce.ID, Value: "zugestellt"})
	}, Named("vermerk"))
}

// oeffneProbe öffnet datei mit dem Ersatztreiber; das Drehbuch ist unscharf.
func oeffneProbe(t *testing.T, datei string, tenant ID) *probe {
	t.Helper()
	buch := &drehbuch{}
	db, err := Open(stoerTreiber{sqliteDriver{path: datei}, buch})
	mussOk(t, err)
	db.beatEvery = time.Hour // Lebenszeichen liefen sonst mit durchs Drehbuch
	registriereStoerModelle(db)
	return &probe{db: db, ctx: WithTenant(context.Background(), tenant), buch: buch, datei: datei, tenant: tenant}
}

func (p *probe) migriere(t *testing.T) *probe {
	t.Helper()
	mussOk(t, p.db.Migrate(context.Background()))
	return p
}

// vorlage ist eine eingerichtete Datenbank, von der jeder Lauf eine Kopie bekommt.
type vorlage struct {
	dateien map[string][]byte // Endung → Inhalt
	tenant  ID
}

func neueVorlage(t *testing.T, einrichten func(*testing.T, *probe)) vorlage {
	t.Helper()
	p := oeffneProbe(t, filepath.Join(t.TempDir(), "vorlage.db"), ID{}).migriere(t)
	info, err := p.db.Tenants().Create(context.Background(), TenantInfo{Name: "t"})
	mussOk(t, err)
	p.tenant, p.ctx = info.ID, WithTenant(context.Background(), info.ID)
	if einrichten != nil {
		einrichten(t, p)
	}
	mussOk(t, p.db.Close())
	v := vorlage{dateien: map[string][]byte{}, tenant: info.ID}
	for _, endung := range []string{"", "-wal"} {
		if data, err := os.ReadFile(p.datei + endung); err == nil {
			v.dateien[endung] = data
		}
	}
	return v
}

func (v vorlage) lauf(t *testing.T) *probe {
	t.Helper()
	datei := filepath.Join(t.TempDir(), "lauf.db")
	for endung, data := range v.dateien {
		mussOk(t, os.WriteFile(datei+endung, data, 0o600))
	}
	return oeffneProbe(t, datei, v.tenant).migriere(t)
}

// ablauf ist eine Arbeit, die an jeder ihrer Anweisungen gestört wird.
type ablauf struct {
	einrichten func(*testing.T, *probe)
	// tun bereitet ungestört vor und liefert die Arbeit; ein zweiter Aufruf
	// wiederholt sie mit denselben Objekten.
	tun func(*testing.T, *probe) func() error
	// schrittweise: Zwischenstände sind erlaubt, eine Wiederholung vollendet.
	schrittweise bool
}

// standAbfragen beschreiben den Bestand ohne IDs und Zeiten, die je Lauf wechseln.
func standAbfragen(log string) []string {
	return []string{
		`SELECT key, value FROM sys_config ORDER BY key, value`,
		`SELECT text FROM stoerzettel ORDER BY text`,
		`SELECT title, status, notes, aggregate_seq FROM ticket ORDER BY title, aggregate_seq`,
		fmt.Sprintf(`SELECT e.data, e.aggregate_seq, t.title FROM %q e LEFT JOIN ticket t ON t.id = e.aggregate_id
			ORDER BY e.data, e.aggregate_seq`, log),
		`SELECT CASE WHEN i.tenant_id IS NULL THEN t.status ELSE 'importing' END
			FROM ormpp_tenants t LEFT JOIN ormpp_tenant_imports i ON i.tenant_id = t.tenant_id ORDER BY 1`,
	}
}

func (p *probe) stand(t *testing.T) string {
	t.Helper()
	var out strings.Builder
	for _, query := range standAbfragen(esEventsTable(p.db.reg.models[reflect.TypeFor[Ticket]()])) {
		out.WriteString(zeilenText(t, p.db.sql, query))
	}
	return out.String()
}

func zeilenText(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	mussOk(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	mussOk(t, err)
	var out strings.Builder
	for rows.Next() {
		werte, ziele := make([]any, len(cols)), make([]any, len(cols))
		for i := range werte {
			ziele[i] = &werte[i]
		}
		mussOk(t, rows.Scan(ziele...))
		fmt.Fprintf(&out, "%s\n", werte)
	}
	mussOk(t, rows.Err())
	return out.String() + "--\n"
}

// pruefeFrei: Keine Verbindung bleibt belegt.
func (p *probe) pruefeFrei(t *testing.T, fall string) {
	t.Helper()
	for _, pool := range []*sql.DB{p.db.sql, p.db.sqlRead} {
		if n := pool.Stats().InUse; n != 0 {
			t.Fatalf("%s: %d Verbindungen hängen", fall, n)
		}
	}
}

// pruefeSchreibbar: Nach der Störung geht ein gewöhnlicher Schreibzugriff.
func (p *probe) pruefeSchreibbar(t *testing.T, fall string) {
	t.Helper()
	ctx, ende := context.WithTimeout(context.Background(), 5*time.Second)
	defer ende()
	if err := Repo[SysConfig](p.db).Insert(ctx, &SysConfig{Key: "danach"}); err != nil {
		t.Errorf("%s: danach nicht schreibbar: %v", fall, err)
	}
}

// zaehle lässt den Ablauf ungestört laufen.
func (a ablauf) zaehle(t *testing.T, v vorlage) (anweisungen []string, davor, danach string) {
	t.Helper()
	p := v.lauf(t)
	defer p.db.Close()
	arbeit := a.tun(t, p)
	davor = p.stand(t)
	p.buch.scharfStellen(0, stoerung{})
	mussOk(t, arbeit())
	p.buch.entschaerfen()
	anweisungen, danach = p.buch.lauf, p.stand(t)
	if len(anweisungen) == 0 || davor == danach {
		t.Fatalf("der Ablauf ändert nichts: %d Anweisungen\n%s", len(anweisungen), davor)
	}
	return anweisungen, davor, danach
}

func pruefeAblauf(t *testing.T, a ablauf) {
	t.Helper()
	v := neueVorlage(t, a.einrichten)
	anweisungen, davor, danach := a.zaehle(t, v)
	inTeilen(t, 2, anweisungen, stoerungenFuer, func(t *testing.T, stelle int, s stoerung) {
		a.stoere(t, v, stelle, s, davor, danach)
	})
}

// inTeilen verteilt die Stellen auf gleichzeitige Teiltests.
func inTeilen(t *testing.T, teile int, anweisungen []string, faelle func(int, string) []stoerung,
	pruefe func(*testing.T, int, stoerung)) {
	t.Helper()
	for teil := range teile {
		t.Run(fmt.Sprintf("Teil %d", teil+1), func(t *testing.T) {
			t.Parallel()
			for i := teil; i < len(anweisungen); i += teile {
				for _, s := range faelle(i+1, anweisungen[i]) {
					pruefe(t, i+1, s)
				}
			}
		})
	}
}

// stoere: vollständig erledigt oder Fehler und nichts Halbes.
func (a ablauf) stoere(t *testing.T, v vorlage, stelle int, s stoerung, davor, danach string) {
	t.Helper()
	p := v.lauf(t)
	defer p.db.Close()
	arbeit := a.tun(t, p)
	p.buch.scharfStellen(stelle, s)
	err := arbeit()
	_, anweisung := p.buch.entschaerfen()
	if anweisung == "" {
		return
	}
	fall := fmt.Sprintf("%s bei %d (%.70q): %v", s.name, stelle, anweisung, err)
	p.pruefeFrei(t, fall)
	got := p.stand(t)
	unfertig := strings.Contains(got, "[importing]")
	switch {
	case err == nil && got != danach && !a.schrittweise:
		t.Errorf("%s: Erfolg gemeldet, Stand:\n%s", fall, got)
	case got != davor && got != danach && !a.schrittweise && !unfertig:
		t.Errorf("%s: halb erledigt:\n%s\ndavor:\n%s", fall, got, davor)
	case err != nil && got == danach && !s.nachher:
		t.Logf("%s: Fehler, obwohl vollständig erledigt", fall)
	}
	switch {
	case got == danach:
	case a.schrittweise: // eine Instanz wartet nach Fehlern, eine neue legt sofort los
		p = p.neuStarten(t)
		defer p.db.Close()
		a.wiederhole(t, p, a.tun(t, p), fall, danach)
	default:
		a.wiederhole(t, p, arbeit, fall, danach)
	}
	p.pruefeSchreibbar(t, fall)
}

// neuStarten öffnet die Datenbank neu, nachdem die Sperren der alten Instanz
// abgelaufen sind.
func (p *probe) neuStarten(t *testing.T) *probe {
	t.Helper()
	mustExec(t, p.db, `DELETE FROM ormpp_leases`)
	mussOk(t, p.db.Close())
	return oeffneProbe(t, p.datei, p.tenant).migriere(t)
}

// wiederhole: Ein zweiter, ungestörter Versuch vollendet die Arbeit.
func (a ablauf) wiederhole(t *testing.T, p *probe, arbeit func() error, fall, danach string) {
	t.Helper()
	err := arbeit()
	if errors.Is(err, ErrTenantBusy) { // die Freigabe selbst war gestört, die Sperre läuft ab
		t.Logf("%s: Wiederholung wartet auf die Sperre", fall)
		return
	}
	if got := p.stand(t); err != nil || got != danach {
		t.Errorf("%s: Wiederholung: %v\n%s\nerwartet:\n%s", fall, err, got, danach)
	}
}

// --- Die Abläufe ---

// zweiTickets legt den Bestand an: zwei Aggregate, drei Events, ein Zettel.
func zweiTickets(t *testing.T, p *probe) {
	t.Helper()
	for titel, events := range map[string][]any{
		"alt":     {TicketOpened{Title: "alt"}, NoteAdded{Note: "eins"}},
		"zweites": {TicketOpened{Title: "zweites"}},
	} {
		if _, err := New[Ticket](p.db).Append(p.ctx, events...); err != nil {
			t.Fatalf("%s: %v", titel, err)
		}
	}
	mussOk(t, Repo[Stoerzettel](p.db).Insert(p.ctx, &Stoerzettel{Text: "alt"}))
	mussOk(t, Repo[SysConfig](p.db).Insert(p.ctx, &SysConfig{Key: "bestand", Value: "alt"}))
}

func (p *probe) altesTicket(t *testing.T) ID {
	t.Helper()
	var id ID
	mussOk(t, p.db.sql.QueryRow(`SELECT id FROM ticket WHERE title = 'alt'`).Scan(&id))
	return id
}

func TestStoerungBeimAnlegen(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{tun: func(_ *testing.T, p *probe) func() error {
		zettel := []*Stoerzettel{{Text: "a"}, {Text: "b"}, {Text: "c"}}
		return func() error { return Repo[Stoerzettel](p.db).InsertMany(p.ctx, zettel) }
	}})
}

func TestStoerungBeimErstenAppend(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{tun: func(_ *testing.T, p *probe) func() error {
		ticket := New[Ticket](p.db)
		return func() error {
			_, err := ticket.Append(p.ctx, TicketOpened{Title: "neu"}, NoteAdded{Note: "n"})
			return err
		}
	}})
}

// Dasselbe Objekt wird wiederholt: Ein gescheiterter Append darf seinen Stand
// nicht verändert lassen.
func TestStoerungBeimWeiterenAppend(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{einrichten: zweiTickets, tun: func(t *testing.T, p *probe) func() error {
		ticket, err := Load[Ticket](p.ctx, p.db, p.altesTicket(t))
		mussOk(t, err)
		return func() error {
			_, err := ticket.Append(p.ctx, NoteAdded{Note: "zwei"}, TicketClosed{})
			return err
		}
	}})
}

// mehrereSchreibvorgaenge ist der Rumpf der Transaktion.
func mehrereSchreibvorgaenge(ctx context.Context, tx Tx, alt ID) error {
	if err := Repo[SysConfig](tx).Insert(ctx, &SysConfig{Key: "eins"}); err != nil {
		return err
	}
	ticket, err := Load[Ticket](ctx, tx, alt)
	if err != nil {
		return err
	}
	if _, err := ticket.Append(ctx, NoteAdded{Note: "in Tx"}); err != nil {
		return err
	}
	if _, err := New[Ticket](tx).Append(ctx, TicketOpened{Title: "neu"}); err != nil {
		return err
	}
	_, err = Query[SysConfig](tx, ctx).Where(Eq("Key", "bestand")).UpdateSet(Set("Value", "neu"))
	return err
}

func TestStoerungInDerTransaktion(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{einrichten: zweiTickets, tun: func(t *testing.T, p *probe) func() error {
		alt := p.altesTicket(t)
		return func() error {
			return p.db.Tx(p.ctx, func(tx Tx) error { return mehrereSchreibvorgaenge(p.ctx, tx, alt) })
		}
	}})
}

func TestStoerungBeimNeuaufbau(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{
		einrichten: func(t *testing.T, p *probe) {
			zweiTickets(t, p)
			mustExec(t, p.db, `UPDATE ticket SET status = 'veraltet'`)
		},
		tun: func(_ *testing.T, p *probe) func() error {
			return func() error { return RebuildProjection[Ticket](p.ctx, p.db) }
		},
	})
}

// Die Worker arbeiten in Schritten und holen Versäumtes später nach.
func TestStoerungInDerProjektion(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{
		schrittweise: true,
		einrichten: func(t *testing.T, p *probe) {
			zweiTickets(t, p)
			mustExec(t, p.db, `DELETE FROM ticket`)
		},
		tun: func(_ *testing.T, p *probe) func() error {
			m := p.db.reg.models[reflect.TypeFor[Ticket]()]
			return func() error { return p.db.newRegionWorker("").processProjection(context.Background(), m) }
		},
	})
}

func TestStoerungImReaktor(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, ablauf{schrittweise: true, einrichten: zweiTickets, tun: func(_ *testing.T, p *probe) func() error {
		return func() error { return p.db.newRegionWorker("").processReactor(context.Background(), p.db.reactors[0]) }
	}})
}

// importAblauf spielt in einen archivierten Tenant mit neuerem Bestand einen
// älteren Auszug ein.
func importAblauf() ablauf {
	var auszug []byte
	return ablauf{
		einrichten: func(t *testing.T, p *probe) {
			zweiTickets(t, p)
			auszug = export(t, p.db, p.tenant)
			mussOk(t, Repo[Stoerzettel](p.db).Insert(p.ctx, &Stoerzettel{Text: "erst danach"}))
			mustAppend(t, p, p.altesTicket(t), TicketClosed{})
			mussOk(t, p.db.Tenants().Archive(context.Background(), p.tenant))
		},
		tun: func(_ *testing.T, p *probe) func() error {
			return func() error {
				return p.db.Tenants().Import(context.Background(), p.tenant, bytes.NewReader(auszug))
			}
		},
	}
}

func TestStoerungBeimImport(t *testing.T) {
	t.Parallel()
	pruefeAblauf(t, importAblauf())
}

// leererImport spielt einen Auszug in einen aktiven Tenant ohne Daten ein.
func leererImport() ablauf {
	a := importAblauf()
	var auszug []byte
	a.einrichten = func(t *testing.T, p *probe) {
		zweiTickets(t, p)
		auszug = export(t, p.db, p.tenant)
		bg := context.Background()
		mussOk(t, p.db.Tx(bg, func(tx Tx) error { return p.db.deleteTenantData(bg, tx, p.tenant) }))
	}
	a.tun = func(_ *testing.T, p *probe) func() error {
		return func() error {
			return p.db.Tenants().Import(context.Background(), p.tenant, bytes.NewReader(auszug))
		}
	}
	return a
}

// gestoerterImport lässt den Import laufen und stört die Anweisung, die wann wählt.
func gestoerterImport(t *testing.T, a ablauf, s stoerung, wann func(string) bool) (p *probe, status string, err error) {
	t.Helper()
	v := neueVorlage(t, a.einrichten)
	p = v.lauf(t)
	t.Cleanup(func() { _ = p.db.Close() })
	arbeit := a.tun(t, p)
	p.buch.wann = wann
	p.buch.scharfStellen(0, s)
	err = arbeit()
	if _, getroffen := p.buch.entschaerfen(); getroffen == "" {
		t.Fatal("keine Anweisung gestört")
	}
	info, getErr := p.db.Tenants().Get(context.Background(), p.tenant)
	mussOk(t, getErr)
	return p, info.Status, err
}

// alterZettel steht im Stand, solange die Zeile aus dem Bestand oder dem Auszug da ist.
const alterZettel = "[alt]\n"

// loeschtZettel ist eine Anweisung des Leerens.
func loeschtZettel(anweisung string) bool {
	return strings.HasPrefix(anweisung, "DELETE FROM") && strings.Contains(anweisung, "stoerzettel")
}

// commitNach wählt das erste COMMIT nach einer Anweisung, die passt.
func commitNach(passt func(string) bool) func(string) bool {
	gesehen := false
	return func(anweisung string) bool {
		gesehen = gesehen || passt(anweisung)
		return gesehen && anweisung == "COMMIT"
	}
}

// schreibtStapel: Die Marke hält zum ersten Mal die Transaktion eines Stapels fest. Die
// Einfügungen selbst laufen vorbereitet am Drehbuch vorbei.
func schreibtStapel(anweisung string) bool {
	return strings.HasPrefix(anweisung, "UPDATE ormpp_tenant_imports SET started_by = started_by")
}

// Geht beim Leeren nur die Antwort auf COMMIT verloren, ist der alte Bestand
// weg: Der Tenant muss dann erkennbar unvollständig bleiben.
func TestImportVerlorenesCommitBeimLeeren(t *testing.T) {
	t.Parallel()
	p, status, err := gestoerterImport(t, importAblauf(), antwortVerloren, commitNach(loeschtZettel))
	if got := p.stand(t); err == nil || strings.Contains(got, alterZettel) || status != "importing" {
		t.Errorf("Status %q nach %v, Bestand:\n%s", status, err, got)
	}
}

// Stehen in einem leeren Tenant die ersten Zeilen, ohne dass der Import das
// erfahren hat, bleibt er ebenso unvollständig.
func TestImportVerlorenesCommitBeimErstenSchreiben(t *testing.T) {
	t.Parallel()
	p, status, err := gestoerterImport(t, leererImport(), antwortVerloren, commitNach(schreibtStapel))
	if got := p.stand(t); err == nil || !strings.Contains(got, alterZettel) || status != "importing" {
		t.Errorf("Status %q nach %v, Bestand:\n%s", status, err, got)
	}
}

// Scheitert der Import, ehe er etwas verändert hat, gilt wieder der alte Status.
func TestImportOhneAenderungSetztDenStatusZurueck(t *testing.T) {
	t.Parallel()
	for name, fall := range map[string]struct {
		a      ablauf
		wann   func(string) bool
		status string
		daten  bool
	}{
		"beim Leeren":           {importAblauf(), loeschtZettel, "archived", true},
		"beim ersten Schreiben": {leererImport(), commitNach(schreibtStapel), "active", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, status, err := gestoerterImport(t, fall.a, stoerung{err: abgerissen}, fall.wann)
			if got := p.stand(t); err == nil || status != fall.status || strings.Contains(got, alterZettel) != fall.daten {
				t.Errorf("Status %q nach %v, Bestand:\n%s", status, err, got)
			}
		})
	}
}

func mustAppend(t *testing.T, p *probe, id ID, events ...any) {
	t.Helper()
	ticket, err := Load[Ticket](p.ctx, p.db, id)
	mussOk(t, err)
	_, err = ticket.Append(p.ctx, events...)
	mussOk(t, err)
}

// --- Gemeinsames Schreiben ---
// Der gebündelte Append läuft nur auf Backends mit unnest. Statt einer Datenbank
// antwortet ein Treiber nach Drehbuch; geprüft wird, was er als committet sähe.

type skriptDB struct {
	mu sync.Mutex
	// stoert: anweisung ist BEGIN, SPERRE, SCHREIBEN oder COMMIT, ids sind die
	// Aggregate des Stapels.
	stoert      func(anweisung string, ids []string) (err error, nachher bool)
	offen, fest []string // Aggregat je geschriebenem Event
}

func (s *skriptDB) Connect(context.Context) (driver.Conn, error) { return skriptConn{s}, nil }
func (s *skriptDB) Driver() driver.Driver                        { return nil }

func (s *skriptDB) antworte(anweisung string) (error, bool) {
	if s.stoert == nil {
		return nil, false
	}
	return s.stoert(anweisung, s.offen)
}

type skriptConn struct{ s *skriptDB }

func (c skriptConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("nicht vorgesehen") }
func (c skriptConn) Close() error                        { return nil }
func (c skriptConn) Begin() (driver.Tx, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.offen = nil
	if err, _ := c.s.antworte("BEGIN"); err != nil {
		return nil, err
	}
	return skriptTx(c), nil
}

// CheckNamedValue lässt die Listen je Spalte durch.
func (c skriptConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c skriptConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	err, _ := c.s.antworte("SPERRE")
	return driver.RowsAffected(0), err
}

func (c skriptConn) QueryContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Rows, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.offen = ersteSpalte(args)
	if err, _ := c.s.antworte("SCHREIBEN"); errors.Is(err, sql.ErrNoRows) {
		return &skriptZeilen{}, nil
	} else if err != nil {
		return nil, err
	}
	return &skriptZeilen{werte: []driver.Value{int64(0)}}, nil
}

// ersteSpalte: die Aggregat-IDs der Events stehen als erste Liste in den Werten.
func ersteSpalte(args []driver.NamedValue) (ids []string) {
	for _, a := range args {
		if spalte, ok := a.Value.([]any); ok {
			for _, v := range spalte {
				ids = append(ids, fmt.Sprint(v))
			}
			return ids
		}
	}
	return nil
}

type skriptTx struct{ s *skriptDB }

func (t skriptTx) Commit() error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	err, nachher := t.s.antworte("COMMIT")
	if err == nil || nachher {
		t.s.fest = append(t.s.fest, t.s.offen...)
	}
	t.s.offen = nil
	return err
}

func (t skriptTx) Rollback() error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	t.s.offen = nil
	return nil
}

type skriptZeilen struct{ werte []driver.Value }

func (z *skriptZeilen) Columns() []string { return []string{"top"} }
func (z *skriptZeilen) Close() error      { return nil }
func (z *skriptZeilen) Next(ziel []driver.Value) error {
	if len(z.werte) == 0 {
		return io.EOF
	}
	ziel[0], z.werte = z.werte[0], z.werte[1:]
	return nil
}

// buendel sind vier Appends zu je zwei Events auf einer Datenbank, die das
// Drehbuch spielt.
func buendel(t *testing.T) (*DB, *model, *skriptDB, []*appendJob) {
	t.Helper()
	db, err := Open(SQLite(filepath.Join(t.TempDir(), "x.db")))
	mussOk(t, err)
	t.Cleanup(func() { _ = db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	mussOk(t, db.Migrate(context.Background()))
	m := db.reg.models[reflect.TypeFor[Ticket]()]
	skript := &skriptDB{}
	echt, dial := db.sql, db.dial
	db.sql, db.dial = sql.OpenDB(skript), pgDialect{}
	t.Cleanup(func() {
		_ = db.sql.Close()
		db.sql, db.dial = echt, dial
	})
	spalten, _ := logColumns(m)
	var jobs []*appendJob
	for _, id := range []string{"a", "b", "c", "d"} {
		zeile := make([]any, len(spalten))
		zeile[0] = id
		stand, _ := readModelColumns(m)
		jobs = append(jobs, &appendJob{aggregate: id, events: [][]any{zeile, zeile}, state: make([]any, len(stand))})
	}
	return db, m, skript, jobs
}

// pruefeBuendel: Wer Erfolg meldet, steht mit jedem Event genau einmal da, sonst
// gar nicht. Nur ohne Antwort auf COMMIT darf trotz Fehler geschrieben sein.
func pruefeBuendel(t *testing.T, db *DB, skript *skriptDB, jobs []*appendJob, antwortFehlt bool) {
	t.Helper()
	geschrieben := map[string]int{}
	for _, id := range skript.fest {
		geschrieben[id]++
	}
	for _, j := range jobs {
		n := geschrieben[j.aggregate]
		if n != 0 && n != len(j.events) || j.err == nil && n == 0 || j.err != nil && n != 0 && !antwortFehlt {
			t.Errorf("%s: %d Events committet, Fehler %v", j.aggregate, n, j.err)
		}
		if j.err == nil && j.lastSeq == 0 {
			t.Errorf("%s: ohne Geo-Sequenz", j.aggregate)
		}
	}
	if n := db.sql.Stats().InUse; n != 0 {
		t.Errorf("%d Verbindungen hängen", n)
	}
}

func fehlgeschlagen(jobs []*appendJob) (ids []string) {
	for _, j := range jobs {
		if j.err != nil {
			ids = append(ids, j.aggregate)
		}
	}
	return ids
}

// Ein vorübergehender Fehler an irgendeiner Stelle wird wiederholt oder kommt bei
// allen an; ein Fehler, der an einem Aggregat hängt, trifft nur dieses.
func TestStoerungBeimGemeinsamenSchreiben(t *testing.T) {
	t.Parallel()
	stoerungen := []stoerung{{name: "Verbindungsabbruch", err: abgerissen},
		pgStoerung("Schreibkonflikt", "40001", "could not serialize access"), antwortVerloren}
	for _, anweisung := range []string{"BEGIN", "SPERRE", "SCHREIBEN", "COMMIT"} {
		for _, s := range stoerungen {
			t.Run(anweisung+" "+s.name, func(t *testing.T) {
				db, m, skript, jobs := buendel(t)
				getroffen := false
				skript.stoert = func(a string, _ []string) (error, bool) {
					if a != anweisung || getroffen {
						return nil, false
					}
					getroffen = true
					return s.err, s.nachher
				}
				db.writeAppends(m, "local", jobs)
				antwortFehlt := s.nachher && anweisung == "COMMIT"
				pruefeBuendel(t, db, skript, jobs, antwortFehlt)
				if isRetryable(s.err) && len(fehlgeschlagen(jobs)) != 0 {
					t.Errorf("Konflikt nicht wiederholt: %v", fehlgeschlagen(jobs))
				}
				if !getroffen {
					t.Error("Störung nicht erreicht")
				}
			})
		}
	}
}

func TestEinzelnerAppendHaeltDasBuendelNichtAuf(t *testing.T) {
	t.Parallel()
	for name, fehler := range map[string]error{
		"abgewiesene Werte": &pgconn.PgError{Code: "22001", Message: "value too long"},
		"umgezogen":         sql.ErrNoRows,
		"Sperre":            &pgconn.PgError{Code: "55P03", Message: "lock timeout"},
		"abgebrochen":       &pgconn.PgError{Code: "57014", Message: "statement timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			db, m, skript, jobs := buendel(t)
			skript.stoert = func(a string, ids []string) (error, bool) {
				if a == "SCHREIBEN" && slices.Contains(ids, "c") {
					return fehler, false
				}
				return nil, false
			}
			db.writeAppends(m, "local", jobs)
			pruefeBuendel(t, db, skript, jobs, false)
			if got := fehlgeschlagen(jobs); !slices.Equal(got, []string{"c"}) {
				t.Errorf("gescheitert: %v, erwartet nur c", got)
			}
		})
	}
}

// --- Einrichten ---

// schemaAbfrage beschreibt Tabellen, Spalten, Indizes und Trigger.
const schemaAbfrage = `SELECT m.type, m.name, (SELECT group_concat(name) FROM pragma_table_info(m.name))
	FROM sqlite_master m ORDER BY m.type, m.name`

// neueProbe ist eine leere Datenbank, auf der noch kein Migrate lief.
func neueProbe(t *testing.T) *probe {
	t.Helper()
	return oeffneProbe(t, filepath.Join(t.TempDir(), "neu.db"), ID{})
}

// Ein an einer Anweisung gestörtes Migrate holt der nächste Start nach.
func TestStoerungBeimEinrichten(t *testing.T) {
	t.Parallel()
	p := neueProbe(t)
	p.buch.scharfStellen(0, stoerung{})
	p.migriere(t)
	p.buch.entschaerfen()
	anweisungen, want := p.buch.lauf, zeilenText(t, p.db.sql, schemaAbfrage)
	mussOk(t, p.db.Close())
	t.Logf("%d Anweisungen", len(anweisungen))
	inTeilen(t, 4, anweisungen, eineJeStelle, func(t *testing.T, stelle int, s stoerung) {
		stoereEinrichten(t, stelle, s, want)
	})
}

// eineJeStelle hält den langen Ablauf kurz: je Anweisung ein Fehler, bei
// jedem zweiten Schreiben die verlorene Antwort.
func eineJeStelle(stelle int, anweisung string) []stoerung {
	if schreibt(anweisung) && stelle%2 == 1 {
		return []stoerung{antwortVerloren}
	}
	return []stoerung{stoerungReihum(stelle)}
}

func stoereEinrichten(t *testing.T, stelle int, s stoerung, want string) {
	t.Helper()
	p := neueProbe(t)
	p.buch.scharfStellen(stelle, s)
	err := p.db.Migrate(context.Background())
	_, anweisung := p.buch.entschaerfen()
	fall := fmt.Sprintf("%s bei %d (%.70q): %v", s.name, stelle, anweisung, err)
	p.pruefeFrei(t, fall)
	if got := zeilenText(t, p.db.sql, schemaAbfrage); err == nil && got != want {
		t.Errorf("%s: Erfolg gemeldet, Schema unvollständig:\n%s", fall, got)
	}
	// Bleibt die Sperre liegen, läuft sie ab; vor ihrer Tabelle gibt es keine.
	_, _ = p.db.sql.Exec(`DELETE FROM ormpp_leases`)
	mussOk(t, p.db.Close())
	neu := oeffneProbe(t, p.datei, ID{})
	defer neu.db.Close()
	if err := neu.db.Migrate(context.Background()); err != nil {
		t.Errorf("%s: nächster Start: %v", fall, err)
		return
	}
	if got := zeilenText(t, neu.db.sql, schemaAbfrage); got != want {
		t.Errorf("%s: Schema nach dem nächsten Start:\n%s\nerwartet:\n%s", fall, got, want)
	}
	neu.pruefeBenutzbar(t, fall)
}

// pruefeBenutzbar schreibt in jedes Model eines frisch eingerichteten Bestands.
func (p *probe) pruefeBenutzbar(t *testing.T, fall string) {
	t.Helper()
	info, err := p.db.Tenants().Create(context.Background(), TenantInfo{Name: "t"})
	if err != nil {
		t.Errorf("%s: Tenant anlegen: %v", fall, err)
		return
	}
	ctx := WithTenant(context.Background(), info.ID)
	if _, err := New[Ticket](p.db).Append(ctx, TicketOpened{Title: "x"}); err != nil {
		t.Errorf("%s: Append: %v", fall, err)
	}
	if err := Repo[Stoerzettel](p.db).Insert(ctx, &Stoerzettel{Text: "x"}); err != nil {
		t.Errorf("%s: Insert: %v", fall, err)
	}
	p.pruefeSchreibbar(t, fall)
}
