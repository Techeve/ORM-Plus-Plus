package orm

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// Beide Stände heißen SperrDoc und damit dieselbe Tabelle.
func registriereSperrDocAlt(db *DB) {
	type SperrDoc struct {
		ID    ID `orm:"pk"`
		Titel string
	}
	Register[SperrDoc](db, CRUD())
}

func registriereSperrDocNeu(db *DB) {
	type SperrDoc struct {
		ID    ID `orm:"pk"`
		Titel string
		Notiz string
	}
	Register[SperrDoc](db, CRUD())
	SchemaVersion(db, 2)
}

// sperrLage legt die Tabelle an und hält sie mit einer lesenden Transaktion fest.
func sperrLage(t *testing.T) (neu *DB, ende func()) {
	t.Helper()
	if os.Getenv("ORMPP_TEST_BACKEND") != "postgres" {
		t.Skip("braucht Tabellensperren wie in PostgreSQL")
	}
	bg := context.Background()
	store := newTestStore(t)
	alt, err := Open(store())
	mussOk(t, err)
	t.Cleanup(func() { alt.Close() })
	registriereSperrDocAlt(alt)
	mussOk(t, alt.Migrate(bg))

	leser, err := alt.sql.BeginTx(bg, nil)
	mussOk(t, err)
	_, err = leser.ExecContext(bg, `SELECT COUNT(*) FROM sperr_doc`)
	mussOk(t, err)

	neu, err = Open(store())
	mussOk(t, err)
	t.Cleanup(func() { neu.Close() })
	registriereSperrDocNeu(neu)
	// Zuletzt angemeldet, läuft also zuerst: Close wartete sonst auf die Sperre.
	t.Cleanup(func() { _ = leser.Rollback() })
	return neu, func() { mussOk(t, leser.Rollback()) }
}

// Eine wartende Schemaänderung darf die Tabelle nicht für alle anderen anhalten.
func TestSchemaaenderungHaeltLeserNichtAuf(t *testing.T) {
	t.Parallel()
	neu, ende := sperrLage(t)
	fertig := make(chan struct{})
	var errMigrate error
	go func() {
		defer close(fertig)
		errMigrate = neu.Migrate(context.Background())
	}()
	wartetAufSperre(neu, fertig)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var n int
	if err := neu.q().QueryRowContext(ctx, `SELECT COUNT(*) FROM sperr_doc`).Scan(&n); err != nil {
		t.Fatalf("Lesen neben der wartenden Schemaänderung: %v", err)
	}
	ende()
	<-fertig
	if errMigrate != nil {
		t.Fatalf("Migrate nach Freigabe der Sperre: %v", errMigrate)
	}
}

func TestSchemaaenderungGibtNachFristAuf(t *testing.T) {
	t.Parallel()
	neu, _ := sperrLage(t)
	neu.lockPatience = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err := neu.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "sperr_doc") || !strings.Contains(err.Error(), "Sperre") {
		t.Fatalf("Migrate: %v, erwartet Fehler mit Tabelle", err)
	}
}
