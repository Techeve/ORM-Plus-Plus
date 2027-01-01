package orm

import (
	"context"
	"slices"
	"strings"
	"testing"
)

// nlWarteschlange trägt eine Änderung ein, wie es ein Trigger täte; tenant "" wie ältere Stände.
func nlWarteschlange(t *testing.T, db *DB, id ID, op, tenant string) {
	t.Helper()
	_, err := db.q().ExecContext(context.Background(), `INSERT INTO ormpp_dualwrite_queue (tbl, pk, op, tenant_id, changed_at)
		VALUES ('customer', ?, ?, ?, '')`, id.String(), op, tenant)
	mussOk(t, err)
}

func nlZurueckgestelltWegen(t *testing.T, db *DB, meldung string) {
	t.Helper()
	var last string
	mussOk(t, db.q().QueryRowContext(context.Background(),
		`SELECT last_error FROM ormpp_dualwrite_queue WHERE attempts > 0`).Scan(&last))
	if !strings.Contains(last, meldung) {
		t.Fatalf("zurückgestellt wegen %q, erwartet %q", last, meldung)
	}
}

// Ein Eintrag ohne Änderung der alten Zeile darf neuere Änderungen nicht überschreiben.
func TestNachlaufUnveraenderteAltZeileUeberschreibtNichts(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]ModelOption{"einfach": nil, "versiegelt": {Verified()}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ctx := WithTenant(context.Background(), SingleTenant)
			alt := mussStarten(t, store, kundenGen1(opts...), siegelSchluessel)
			c := &Customer{Name: "c", City: "Ulm"}
			mussEinfuegen(t, alt, ctx, c)
			neu := mussStarten(t, store, kundenGen2(opts...), siegelSchluessel)
			konto := mussLesen[Account](t, neu, ctx, c.ID)
			konto.Address = "neu"
			mussOk(t, Repo[Account](neu).Update(ctx, konto))

			mussOk(t, Repo[Customer](alt).Update(ctx, c))
			nlNurZurueckgestellt(t, neu, 0)

			if got := mussLesen[Account](t, neu, ctx, c.ID); got.Address != "neu" {
				t.Fatalf("neuere Änderung überschrieben: %+v", got)
			}
		})
	}
}

type NlGeheim struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
	Pin  string `orm:"encrypted"`
}

type NlGeheimV1 struct {
	ID   ID     `orm:"pk"`
	Name string `orm:"required"`
	Pin  string `orm:"encrypted"`
}

type NlTresor struct {
	ID  ID     `orm:"pk"`
	Pin string `orm:"encrypted"`
}

func nlTresorGen1(db *DB) { Register[NlGeheim](db, CRUD()) }

func nlTresorGen2(fn func(context.Context, NlGeheimV1) (NlTresor, error)) func(*DB) {
	return func(db *DB) {
		Register[NlTresor](db, CRUD())
		SchemaVersion(db, 2)
		MigrationTo(db, 2, ReplaceModel[NlGeheimV1, NlTresor](fn))
	}
}

// Gleicher Klartext mit neuer Nonce ist keine Änderung.
func TestNachlaufNeueNonceIstKeineAenderung(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, nlTresorGen1, siegelSchluessel)
	g := &NlGeheim{Name: "g", Pin: "1234"}
	mussEinfuegen(t, alt, ctx, g)
	neu := mussStarten(t, store, nlTresorGen2(func(_ context.Context, old NlGeheimV1) (NlTresor, error) {
		return NlTresor{Pin: old.Pin}, nil
	}), siegelSchluessel)
	mussOk(t, Repo[NlTresor](neu).Update(ctx, &NlTresor{ID: g.ID, Pin: "9999"}))

	mussOk(t, Repo[NlGeheim](alt).Update(ctx, g))
	nlNurZurueckgestellt(t, neu, 0)

	if got := mussLesen[NlTresor](t, neu, ctx, g.ID); got.Pin != "9999" {
		t.Fatalf("neuere Änderung überschrieben: %+v", got)
	}
}

func TestNachlaufSpaetesAnlegenHoltGeloeschtesNichtZurueck(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, ctx, c)
	neu := mussStarten(t, store, kundenGen2())
	mussOk(t, Repo[Account](neu).Delete(ctx, c.ID))

	nlWarteschlange(t, neu, c.ID, "insert", SingleTenant.String())
	nlNurZurueckgestellt(t, neu, 0)

	nlFehlt[Account](t, neu, ctx, c.ID)
}

// Legt die alte Generation eine ID neu an, die sie vorher gelöscht hat, kommt die neue Zeile an.
func TestNachlaufNeuAngelegteIDKommtAn(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	c := &Customer{Name: "c"}
	mussEinfuegen(t, alt, ctx, c)
	neu := mussStarten(t, store, kundenGen2())
	mussOk(t, Repo[Account](neu).Delete(ctx, c.ID))

	mussOk(t, Repo[Customer](alt).Delete(ctx, c.ID))
	mussEinfuegen(t, alt, ctx, &Customer{ID: c.ID, Name: "wieder"})
	nlNurZurueckgestellt(t, neu, 0)

	if got := mussLesen[Account](t, neu, ctx, c.ID); got.Name != "wieder" {
		t.Fatalf("neue Zeile fehlt: %+v", got)
	}
}

func TestNachlaufAnlegenUeberschreibtKeineFremdeZeile(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	eigen := &Account{Name: "eigen"}
	mussEinfuegen(t, neu, ctx, eigen)

	mussEinfuegen(t, alt, ctx, &Customer{ID: eigen.ID, Name: "anders"})
	nlNurZurueckgestellt(t, neu, 1)

	nlZurueckgestelltWegen(t, neu, ErrUniqueConflict.Error())
	if got := mussLesen[Account](t, neu, ctx, eigen.ID); got.Name != "eigen" {
		t.Fatalf("fremde Zeile überschrieben: %+v", got)
	}
}

func TestNachlaufLoeschtNurEigeneKopien(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	eigen := &Account{Name: "eigen"}
	mussEinfuegen(t, neu, ctx, eigen)

	mussEinfuegen(t, alt, ctx, &Customer{ID: eigen.ID, Name: "anders"})
	mussOk(t, Repo[Customer](alt).Delete(ctx, eigen.ID))
	nlNurZurueckgestellt(t, neu, 0)

	mussLesen[Account](t, neu, ctx, eigen.ID)
}

func TestNachlaufLoeschungOhneTenantBrauchtEindeutigeZuordnung(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, kundenGen2())
	b := nlMandant(t, neu, "b")
	eigen := &Account{Name: "eigen"}
	mussEinfuegen(t, neu, b, eigen)

	nlWarteschlange(t, neu, eigen.ID, "delete", "")
	nlNurZurueckgestellt(t, neu, 1)

	mussLesen[Account](t, neu, b, eigen.ID)
}

// Ein von Hand geänderter Eintrag der Zuordnung lenkt keine Zeile auf eine andere.
func TestNachlaufPrueftDieZuordnung(t *testing.T) {
	t.Parallel()
	for name, aendern := range map[string]string{
		"umgelenkt":      `UPDATE ormpp_dualwrite_ids SET new_id = ? WHERE old_id = ?`,
		"ohne Pruefwert": `UPDATE ormpp_dualwrite_ids SET new_id = ?, old_state = '', mac = '' WHERE old_id = ?`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			ctx := WithTenant(context.Background(), SingleTenant)
			alt := mussStarten(t, store, kundenGen1(Verified()), siegelSchluessel)
			a, admin := &Customer{Name: "a"}, &Customer{Name: "admin"}
			mussEinfuegen(t, alt, ctx, a, admin)
			neu := mussStarten(t, store, kundenGen2(Verified()), siegelSchluessel)

			_, err := neu.q().ExecContext(context.Background(), aendern, admin.ID.String(), a.ID.String())
			mussOk(t, err)
			nlWarteschlange(t, neu, a.ID, "update", SingleTenant.String())
			nlNurZurueckgestellt(t, neu, 1)

			nlZurueckgestelltWegen(t, neu, ErrIntegrity.Error())
			if got := mussLesen[Account](t, neu, ctx, admin.ID); got.Name != "admin" {
				t.Fatalf("Zeile überschrieben: %+v", got)
			}
		})
	}
}

// nlAlterStand macht aus der Umstellung eine, die ein älterer Bibliotheksstand begonnen hat.
func nlAlterStand(t *testing.T, db *DB) {
	t.Helper()
	vonHand(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'origins:%'`,
		`DELETE FROM ormpp_dualwrite_ids WHERE new_id = old_id`,
		`UPDATE ormpp_dualwrite_ids SET old_state = '', mac = ''`)
}

// nlAendernUndAbschliessen ändert, löscht und legt über die alte Instanz an und schließt ab.
func nlAendernUndAbschliessen(t *testing.T, alt, neu *DB, ctx context.Context, bleibt, weg *Customer) {
	t.Helper()
	bleibt.City = "Ulm"
	mussOk(t, Repo[Customer](alt).Update(ctx, bleibt))
	mussOk(t, Repo[Customer](alt).Delete(ctx, weg.ID))
	mussEinfuegen(t, alt, ctx, &Customer{Name: "spaeter"})
	nlNurZurueckgestellt(t, neu, 0)
	mussOk(t, alt.Close())
	mussOk(t, neu.FinalizeMigration(context.Background(), 2))
	if got := nlKonten(t, neu, ctx); !slices.Equal(got, []string{"bleibt/, Ulm", "spaeter/, "}) {
		t.Fatalf("Konten %v", got)
	}
}

func TestNachlaufUmstellungEinesAelterenStandsLaeuftZuEnde(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1(), siegelSchluessel)
	bleibt, weg := &Customer{Name: "bleibt"}, &Customer{Name: "weg"}
	mussEinfuegen(t, alt, ctx, bleibt, weg)
	neu := mussStarten(t, store, kundenGen2(), siegelSchluessel)
	nlAlterStand(t, neu)

	nlAendernUndAbschliessen(t, alt, neu, ctx, bleibt, weg)
}

// Arbeitet eine ältere Instanz derselben Zielversion mit, fehlen ihre Einträge:
// Ändern und Löschen wirken dann wie bisher.
func TestNachlaufNebenAelteremBibliotheksstand(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	bg := context.Background()
	ctx := WithTenant(bg, SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	bleibt, weg := &Customer{Name: "bleibt"}, &Customer{Name: "weg"}
	mussEinfuegen(t, alt, ctx, bleibt, weg)
	neu := mussStarten(t, store, kundenGen2())
	_, err := neu.q().ExecContext(bg, `INSERT INTO ormpp_instances (instance_id, hostname, geo, migration_role,
		app_version, schema_version, started_at, last_heartbeat) VALUES ('aelter', 'h', '', 0, '', 2, ?, ?)`,
		nowUTC().Format(timeFormat), nowUTC().Format(timeFormat))
	mussOk(t, err)
	mussOk(t, neu.heartbeat(bg))
	vonHand(t, neu, `DELETE FROM ormpp_dualwrite_ids`, `DELETE FROM ormpp_instances WHERE instance_id = 'aelter'`)

	nlAendernUndAbschliessen(t, alt, neu, ctx, bleibt, weg)
}
