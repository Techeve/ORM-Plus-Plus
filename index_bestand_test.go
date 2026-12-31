package orm

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// zufallsText lässt sich nicht verdichten und passt in keinen Indexeintrag.
func zufallsText() string {
	b := make([]byte, 3000)
	_, _ = rand.Read(b)
	return base64.StdEncoding.EncodeToString(b)
}

// Passt ein Altbestand in keinen Index, nennt der Abgleich Tabelle und
// Schlüssel und baut nicht endlos von vorn.
func TestIndexUeberZuLangemBestand(t *testing.T) {
	t.Parallel()
	brauchtServer(t)
	if os.Getenv("ORMPP_TEST_BACKEND") == "yugabyte" {
		t.Skip("YugabyteDB kennt diese Grenze nicht")
	}
	bg, store := context.Background(), newTestStore(t)
	ohne := func(db *DB) {
		type AltAkte struct {
			ID    ID `orm:"pk"`
			Titel string
		}
		Register[AltAkte](db, CRUD())
	}
	mitIndex := func(db *DB) {
		type AltAkte struct {
			ID    ID     `orm:"pk"`
			Titel string `orm:"index"`
		}
		Register[AltAkte](db, CRUD())
	}
	mitUnique := func(db *DB) {
		type AltAkte struct {
			ID    ID     `orm:"pk"`
			Titel string `orm:"unique"`
		}
		Register[AltAkte](db, CRUD())
	}
	db := syncDB(t, store, nil, ohne)
	id := NewID().String()
	mustExec(t, db, `INSERT INTO "alt_akte" (id, titel, tenant_id, geo) VALUES (?, ?, ?, 'local')`,
		id, zufallsText(), SingleTenant.String())
	db.Close()

	db = syncDB(t, store, nil, mitIndex)
	var h IndexHealth
	bis(t, "Fehler gemeldet", func() bool {
		h = indexHealth(t, db)
		return strings.Contains(h.Err, id)
	})
	if !strings.Contains(h.Err, "alt_akte") || len(h.Pending) != 1 {
		t.Fatalf("Health: %+v", h)
	}
	ende := make(chan struct{})
	go func() { db.indexes.wg.Wait(); close(ende) }()
	select {
	case <-ende: // er versucht es nicht weiter
	case <-time.After(time.Minute):
		t.Fatal("der Abgleich baut weiter von vorn")
	}
	db.Close()

	upgrade := syncOpen(t, store, nil, mitUnique)
	SchemaVersion(upgrade, 2)
	err := upgrade.Migrate(bg)
	if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), id) {
		t.Fatalf("Migrate mit unique: %v, erwartet ErrInvalidValue mit Schlüssel", err)
	}
}

// Nur eine schon früher deklarierte Regel darf Dubletten hinterlassen: Eine
// neue Regel mit vergebenem Indexnamen hält das Upgrade an.
func TestNeueRegelMitDublettenHaeltDasUpgradeAn(t *testing.T) {
	t.Parallel()
	alt := func(db *DB) {
		type Paarregel struct {
			ID       ID     `orm:"pk"`
			UserName string `orm:"unique"`
			User     string
			Name     string
		}
		Register[Paarregel](db, CRUD())
	}
	type Paarregel struct {
		ID       ID     `orm:"pk"`
		UserName string `orm:"unique"`
		User     string
		Name     string
	}
	neu := func(db *DB) { Register[Paarregel](db, CRUD(), Unique("User", "Name")) }

	dubletten := func(db *DB) {
		for i := range 2 {
			mustExec(t, db, `INSERT INTO "paarregel" (id, user_name, "user", name, tenant_id, geo) VALUES (?, ?, 'u', 'n', ?, 'local')`,
				NewID().String(), fmt.Sprint(i), SingleTenant.String())
		}
	}
	for name, c := range map[string]struct {
		ohneAufzeichnung bool
		want             error
	}{"neue Regel": {false, ErrUniqueConflict}, "Anlage ohne Aufzeichnung": {true, nil}} {
		store := newTestStore(t)
		db := syncDB(t, store, nil, alt)
		dubletten(db)
		if c.ohneAufzeichnung {
			mustExec(t, db, `UPDATE ormpp_schema_state SET unique_rules = ''`)
		}
		db.Close()
		upgrade := syncOpen(t, store, nil, neu)
		SchemaVersion(upgrade, 2)
		if err := upgrade.Migrate(context.Background()); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, erwartet %v", name, err, c.want)
		}
		upgrade.Close() // sein Abgleich baut sonst neben dem nächsten Fall weiter
	}
}

// Scheitert ein Aufbau, ersetzt der Abgleich auf der Tabelle nichts: Sonst
// verschwände die alte Regel, bevor ihr Ersatz steht.
func TestGescheiterterAufbauLaesstDieAlteRegelStehen(t *testing.T) {
	t.Parallel()
	probe := syncDB(t, newTestStore(t), nil, folgeNeu)
	specs, err := probe.wantedIndexes()
	mussOk(t, err)
	var ersatz string
	for _, s := range specs {
		if slices.Equal(s.cols, []string{"tenant_id", "user", "name"}) {
			ersatz = s.name
		}
	}
	store := newTestStore(t)
	db := syncDB(t, store, nil, folgeAlt)
	db.stopIndexSync()
	// Unter dem Namen steht schon etwas, der Ersatz kann nicht entstehen.
	aufEinerVerbindung(t, db, `CREATE TABLE "`+ersatz+`" (a TEXT)`)
	db.Close()

	db = syncDB(t, store, nil, folgeNeu)
	bis(t, "Abgleich meldet den Fehlschlag", func() bool { return indexHealth(t, db).Err != "" })
	if indexUeber(t, db, "folge", "tenant_id", "user", "name") == "" {
		t.Fatal("die alte Regel ist weg")
	}
}
