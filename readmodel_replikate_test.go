package orm

import (
	"context"
	"testing"
)

func flexTicket(regionen ...RegionDecl) func(*DB) {
	return func(db *DB) {
		Register[Ticket](db, EventSourced(), ticketEvents(), GeoFlexible())
		if len(regionen) > 0 {
			Topology(db, regionen...)
		}
	}
}

// replikate liest Heimat und Replikat-Liste der Read-Model-Zeile.
func replikate(t *testing.T, db *DB, id ID) (geo, liste string) {
	t.Helper()
	rows, err := db.q().QueryContext(context.Background(), `SELECT geo, geo_replicas FROM ticket WHERE id = ?`, id.String())
	mussOk(t, err)
	defer rows.Close()
	n := 0
	for rows.Next() {
		mussOk(t, rows.Scan(&geo, &liste))
		n++
	}
	mussOk(t, rows.Err())
	if n != 1 {
		t.Fatalf("%d Read-Model-Zeilen, erwartet 1", n)
	}
	return geo, liste
}

func flexAnlegen(t *testing.T, db *DB, region string) ID {
	t.Helper()
	a := New[Ticket](db)
	_, err := a.Append(WithGeo(einzelTenant, region), TicketOpened{Title: "x"})
	mussOk(t, err)
	return a.ID()
}

func erwarteReplikate(t *testing.T, db *DB, id ID, geo, liste string) {
	t.Helper()
	if g, l := replikate(t, db, id); g != geo || l != liste {
		t.Fatalf("Read-Model: geo=%q Replikate=%q, erwartet %q und %q", g, l, geo, liste)
	}
}

func TestSetGeoAufFlexiblemAggregat(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), flexTicket(Region("eu"), Region("na")))
	id := flexAnlegen(t, db, "eu")
	mussOk(t, Repo[Ticket](db).SetGeo(einzelTenant, id, "na", ReplicateTo("eu")))
	erwarteReplikate(t, db, id, "na", `["eu"]`)

	a, err := Load[Ticket](einzelTenant, db, id)
	mussOk(t, err)
	_, err = a.Append(WithGeo(einzelTenant, "na"), NoteAdded{Note: "nach dem Umzug"})
	mussOk(t, err)
	projiziere(t, db, "Ticket")
	erwarteReplikate(t, db, id, "na", `["eu"]`)
	mussOk(t, RebuildProjection[Ticket](context.Background(), db))
	erwarteReplikate(t, db, id, "na", `["eu"]`)
}

// Bestehende Anlagen bekommen die Spalte ohne neue SchemaVersion.
func TestReadModelBekommtReplikatSpalteNachtraeglich(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussStarten(t, store, flexTicket(Region("eu"), Region("na")))
	id := flexAnlegen(t, db, "eu")
	_, err := db.q().ExecContext(context.Background(), `ALTER TABLE ticket DROP COLUMN geo_replicas`)
	mussOk(t, err)
	mussOk(t, db.Close())

	db = mussStarten(t, store, flexTicket(Region("eu"), Region("na")))
	erwarteReplikate(t, db, id, "eu", `[]`)
	mussOk(t, Repo[Ticket](db).SetGeo(einzelTenant, id, "na", ReplicateAll()))
	erwarteReplikate(t, db, id, "na", `["*"]`)
}

// Projiziert ein Worker am Ziel, bevor die Zeile umzieht, bleiben die Replikate.
func TestMoveTenantBehaeltReplikate(t *testing.T) {
	t.Parallel()
	db := mussStarten(t, newTestStore(t), flexTicket(Region("eu"), Region("na")))
	mandant, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "Kunde"})
	mussOk(t, err)
	ctx := WithTenant(context.Background(), mandant.ID)
	a := New[Ticket](db)
	_, err = a.Append(WithGeo(ctx, "eu"), TicketOpened{Title: "x"})
	mussOk(t, err)
	mussOk(t, Repo[Ticket](db).SetGeo(ctx, a.ID(), "eu", ReplicateTo("na")))
	db.afterMoveBatch = func() error {
		projiziere(t, db, "Ticket")
		return nil
	}
	mussOk(t, db.MoveTenant(context.Background(), mandant.ID, "na"))
	erwarteReplikate(t, db, a.ID(), "na", `["na"]`)
}

func TestGeoUmbauBehaeltReplikate(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db := mussStarten(t, store, flexTicket())
	id := flexAnlegen(t, db, "local")
	mussOk(t, Repo[Ticket](db).SetGeo(einzelTenant, id, "local", ReplicateAll()))
	mussOk(t, db.Close())

	db = mussStarten(t, store, flexTicket(Region("local"), Region("na")))
	erwarteReplikate(t, db, id, "local", `["*"]`)
}
