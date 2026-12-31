package orm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// ohneUnterschrift lässt von der Schlusszeile nur den Typ, wie ein älterer Stand sie schrieb.
func ohneUnterschrift(strom []byte) []byte {
	ende := bytes.LastIndex(strom, []byte("\n{"))
	return append(bytes.Clone(strom[:ende+1]), []byte("{\"type\":\"end\"}\n")...)
}

func export(t *testing.T, db *DB, tenant ID) []byte {
	t.Helper()
	var out bytes.Buffer
	mussOk(t, db.Tenants().Export(context.Background(), tenant, &out))
	return out.Bytes()
}

func ticketTitel(t *testing.T, db *DB, id ID) (titel string) {
	t.Helper()
	mussOk(t, db.q().QueryRowContext(context.Background(), `SELECT title FROM ticket WHERE id = ?`, id.String()).Scan(&titel))
	return titel
}

// Der Auszug ist unterschrieben: Jede Änderung davor fällt auf, bevor etwas gelöscht wird.
func TestImportPrueftUnterschrift(t *testing.T) {
	t.Parallel()
	db := pruefDB(t, newTestStore(t))
	tenant, ctx := pruefTenant(t, db)
	tk := New[Ticket](db)
	_, err := tk.Append(ctx, TicketOpened{Title: "behalten"})
	mussOk(t, err)
	strom := export(t, db, tenant)

	geaendert := []byte(strings.Replace(string(strom), "behalten", "verandert", 1))
	ohne := ohneUnterschrift(strom)
	mitSchalter := []ImportOption{AllowUnsigned()}
	for name, f := range map[string]struct {
		strom []byte
		opts  []ImportOption
		soll  error
	}{
		"Inhalt geändert":                  {geaendert, nil, ErrInvalidExport},
		"Inhalt geändert, AllowUnsigned":   {geaendert, mitSchalter, ErrInvalidExport},
		"ohne Unterschrift":                {ohne, nil, ErrInvalidExport},
		"zweite Schlusszeile":              {append(bytes.Clone(strom), "{\"type\":\"end\"}\n"...), nil, ErrInvalidExport},
		"ohne Unterschrift, AllowUnsigned": {ohne, mitSchalter, nil},
		"unverändert":                      {strom, nil, nil},
		"Leerraum hinter der Schlusszeile": {append(bytes.Clone(strom), "\n\n"...), nil, nil},
	} {
		mussOk(t, db.Tenants().Archive(context.Background(), tenant))
		err := db.Tenants().Import(context.Background(), tenant, bytes.NewReader(f.strom), f.opts...)
		if !errors.Is(err, f.soll) {
			t.Errorf("%s: %v, erwartet %v", name, err, f.soll)
		}
		if titel := ticketTitel(t, db, tk.ID()); titel != "behalten" {
			t.Fatalf("%s: Titel %q", name, titel)
		}
	}
}

// Ein Auszug lässt sich in einen anderen Tenant einspielen, solange die Aggregate frei sind,
// und nach einem Schlüsselwechsel prüft seine Key-ID ihn weiter.
func TestImportUnterschriftNachSchluesselwechsel(t *testing.T) {
	t.Parallel()
	keys := &rotatingKeys{current: "k1", keys: map[string][]byte{"k1": testKey(1), "k2": testKey(2)}}
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) }, Encryption(keys))
	quelle, ctx := pruefTenant(t, db)
	_, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "x"})
	mussOk(t, err)
	strom := export(t, db, quelle)
	mussOk(t, db.Tenants().Archive(context.Background(), quelle))
	mussOk(t, db.Tenants().Purge(context.Background(), quelle))
	keys.current = "k2"

	ziel, _ := pruefTenant(t, db)
	mussOk(t, db.Tenants().Import(context.Background(), ziel, bytes.NewReader(strom)))
}

// Eine Anlage mit anderem Schlüssel unter derselben Key-ID nimmt den Auszug nur mit
// AllowUnsigned; eine ohne Schlüssel kann nichts prüfen.
func TestImportUnterschriftFremderSchluessel(t *testing.T) {
	t.Parallel()
	anlage := func(opts ...OpenOption) (*DB, ID) {
		db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) }, opts...)
		tenant, _ := pruefTenant(t, db)
		return db, tenant
	}
	quelle, tenant := anlage(Encryption(StaticKey(testKey(1))))
	strom := export(t, quelle, tenant)
	var ende map[string]any
	mussOk(t, json.Unmarshal(strom[bytes.LastIndex(strom, []byte("\n{"))+1:], &ende))
	if ende["key_id"] != "static" || ende["mac"] == nil {
		t.Fatalf("Schlusszeile %v", ende)
	}

	fremd, ziel := anlage(Encryption(StaticKey(testKey(2))))
	err := fremd.Tenants().Import(context.Background(), ziel, bytes.NewReader(strom))
	if !errors.Is(err, ErrInvalidExport) {
		t.Fatalf("fremder Schlüssel: %v", err)
	}
	mussOk(t, fremd.Tenants().Import(context.Background(), ziel, bytes.NewReader(strom), AllowUnsigned()))

	ohne, ziel := anlage()
	mussOk(t, ohne.Tenants().Import(context.Background(), ziel, bytes.NewReader(strom)))
	blank := export(t, ohne, ziel)
	if bytes.Contains(blank, []byte(`"mac"`)) {
		t.Fatal("Unterschrift ohne Schlüssel")
	}
}

// Was nach der Prüfung anders gelesen wird, gilt nicht als eingespielt.
func TestImportStromAendertSichNachDerPruefung(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	db := pruefDB(t, newTestStore(t))
	tenant, _ := pruefTenant(t, db)
	geprueft, anders := sicherung(t, db, eroeffnet(db, NewID())), sicherung(t, db, eroeffnet(db, NewID()))

	err := db.Tenants().Import(bg, tenant, &wechselnderStrom{Reader: bytes.NewReader(geprueft), danach: anders})
	if !errors.Is(err, ErrInvalidExport) {
		t.Fatalf("Import: %v, erwartet ErrInvalidExport", err)
	}
	info, err := db.Tenants().Get(bg, tenant)
	mussOk(t, err)
	if info.Status != "importing" || zaehle(t, db, "ticket_events", tenant) != 0 {
		t.Fatalf("Status %q", info.Status)
	}
}

// Ein eigener KeyProvider darf AES-128 liefern, dann geht auch die Unterschrift.
func TestExportMitKurzemSchluessel(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) },
		Encryption(&rotatingKeys{current: "k1", keys: map[string][]byte{"k1": testKey(1)[:16]}}))
	tenant, ctx := pruefTenant(t, db)
	_, err := New[Ticket](db).Append(ctx, TicketOpened{Title: "x"})
	mussOk(t, err)
	strom := export(t, db, tenant)
	mussOk(t, db.Tenants().Archive(context.Background(), tenant))
	mussOk(t, db.Tenants().Import(context.Background(), tenant, bytes.NewReader(strom)))
}
