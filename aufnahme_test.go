package orm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// notizenInDefault legt Notizen an, die vor der Region "na" in der
// DEFAULT-Partition liegen, wie von einer Instanz, die die Region schon kennt.
func notizenInDefault(t *testing.T, store func() Driver, texte ...string) *DB {
	t.Helper()
	db, ctx := geoTestDB(t, store, Region("eu-central"))
	if !partitioniert(db) {
		t.Skip("braucht Partitionen: SQLite kollabiert die Regionen")
	}
	for _, text := range texte {
		if err := Repo[Note](db).Insert(WithGeo(ctx, "eu-central"), &Note{Text: text}); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func sqlAusfuehren(t *testing.T, db *DB, query string, args ...any) {
	t.Helper()
	if _, err := db.q().ExecContext(context.Background(), query, args...); err != nil {
		t.Fatal(err)
	}
}

// aufnehmen startet eine Generation, die die Region "na" deklariert.
func aufnehmen(t *testing.T, store func() Driver, nachKopie func()) *DB {
	t.Helper()
	return oeffne(t, store, 1, func(db *DB) {
		Register[Ticket](db, EventSourced(), ticketEvents())
		Register[Note](db, CRUD())
		if nachKopie != nil {
			db.afterCopyBatch = func() error { nachKopie(); return nil }
		}
	})
}

// erwarteInNa prüft die Texte in der Partition der neuen Region.
func erwarteInNa(t *testing.T, db *DB, erwartet ...string) {
	t.Helper()
	texte, err := queryStrings(context.Background(), db.q(),
		fmt.Sprintf(`SELECT text FROM %q ORDER BY text`, geoPartName("note", "na")), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(texte, erwartet) {
		t.Errorf("Partition na: %v, erwartet %v", texte, erwartet)
	}
}

// Während die Partition entsteht, schreiben andere Instanzen weiter in die
// DEFAULT-Partition: Nichts davon geht verloren.
func TestRegionsaufnahmeBehaeltNebenherGeschriebenes(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := notizenInDefault(t, store, "frueh", "spaet")
	sqlAusfuehren(t, alt, `UPDATE note SET geo = 'na' WHERE text = 'frueh'`)

	geschrieben := false
	neu := aufnehmen(t, store, func() {
		if !geschrieben {
			geschrieben = true
			sqlAusfuehren(t, alt, `UPDATE note SET geo = 'na' WHERE text = 'spaet'`)
		}
	})
	if !geschrieben {
		t.Fatal("Vorlauf: während der Aufnahme wurde nichts geschrieben")
	}
	erwarteInNa(t, neu, "frueh", "spaet")
}

// Ein abgebrochener Lauf kann eine Kopie hinterlassen, während die Zeile in der
// DEFAULT-Partition weiter geändert wurde: Es gilt der Stand von dort.
func TestRegionsaufnahmeNimmtDenNeuerenStand(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := notizenInDefault(t, store, "alt")
	sqlAusfuehren(t, alt, `UPDATE note SET geo = 'na'`)
	part := geoPartName("note", "na")
	sqlAusfuehren(t, alt, fmt.Sprintf(`CREATE TABLE %q (LIKE note INCLUDING DEFAULTS INCLUDING CONSTRAINTS)`, part))
	sqlAusfuehren(t, alt, fmt.Sprintf(`INSERT INTO %q SELECT * FROM note`, part))
	sqlAusfuehren(t, alt, `UPDATE note SET text = 'neu'`)

	erwarteInNa(t, aufnehmen(t, store, nil), "neu")
}

// Zwei verschiedene Ereignisse unter derselben Nummer werden nicht still auf
// eines gekürzt: Migrate nennt die Tabelle, beide bleiben erhalten.
func TestRegionsaufnahmeBehaeltAbweichendeEreignisse(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	alt := notizenInDefault(t, store)
	tenant := neuerTenant(t, alt, "Mandant")
	ticketMitNotiz(t, alt, inRegion(tenant, "eu-central"))
	sqlAusfuehren(t, alt, `UPDATE ticket_events SET geo = 'na'`)
	part := geoPartName("ticket_events", "na")
	sqlAusfuehren(t, alt, fmt.Sprintf(`CREATE TABLE %q (LIKE ticket_events INCLUDING DEFAULTS INCLUDING CONSTRAINTS)`, part))
	sqlAusfuehren(t, alt, fmt.Sprintf(`INSERT INTO %q SELECT * FROM ticket_events WHERE aggregate_seq = 1`, part))
	sqlAusfuehren(t, alt, `UPDATE ticket_events SET event_id = 'anderes' WHERE aggregate_seq = 1`)

	db, err := Open(store())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	Register[Ticket](db, EventSourced(), ticketEvents())
	Register[Note](db, CRUD())
	Topology(db, Region("eu-central"), Region("na"))
	if err := db.Migrate(context.Background()); err == nil || !strings.Contains(err.Error(), part) {
		t.Fatalf("Migrate: %v, erwartet Hinweis auf %s", err, part)
	}
	var n int
	if err := alt.q().QueryRowContext(context.Background(), fmt.Sprintf(
		`SELECT COUNT(*) FROM %q WHERE aggregate_seq = 1`, part)).Scan(&n); err != nil || n != 2 {
		t.Errorf("Ereignisse Nummer 1: %d (%v), erwartet 2", n, err)
	}
}
