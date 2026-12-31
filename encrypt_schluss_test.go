package orm

import (
	"context"
	"testing"
)

// Eine beendete Umstellung bleibt beendet: auch ein zurückgesetzter Stand bringt keine neue Freigabe.

// stufeZuruecksetzen verwirft den Stand der Schritte, nicht aber die Vermerke der Anwendung.
func stufeZuruecksetzen(t *testing.T, db *DB) {
	t.Helper()
	mustExec(t, db, `UPDATE ormpp_schema_state SET schema_version = 1, target_version = 0, phase = 'idle'`)
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE version > 0`)
}

func TestEncryptFieldsNachAbschlussKeineNeueFreigabe(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestellt(t, store, 3)
	stufeZuruecksetzen(t, db)
	for _, id := range []ID{ids[0], ids[2]} {
		setzeRohwert(t, db, "beutel", "daten", id.String(), []byte{})
	}
	setzeRohwert(t, db, "beutel", "daten", ids[1].String(), []byte("neuer wert"))
	abgelehnt(t, store, "daten", "Daten", ids[1])
}

func TestEncryptFieldsAlteFreigabeZaehltNichtMehr(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := beutelAlt(t, store, 3)
	weiter := haltBeutel(t, store, ids[0])
	db, err := beutelNeu(t, store)
	if err == nil {
		t.Fatal("Halt blieb ohne Wirkung")
	}
	const step = "encrypt-open:beutel.code"
	freigabe, err := db.readProgress(context.Background(), 2, step)
	mussOk(t, err)
	weiter(db)
	db, err = beutelNeu(t, store)
	mussOk(t, err)

	stufeZuruecksetzen(t, db)
	mussOk(t, db.writeProgress(context.Background(), db.q(), 2, step, freigabe.lastKey, 0, "open"))
	setzeRohwert(t, db, "beutel", "code", ids[1].String(), []byte("neuer wert"))
	abgelehnt(t, store, "code", "Code", ids[1])
}

// Ein Stand, den eine frühere Version ohne Vermerk beendet hat, bekommt ihn beim nächsten Start.
func TestEncryptFieldsFruehererAbschlussWirdVermerkt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	db, ids := umgestellt(t, store, 3)
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'encrypt-closed:%'`)
	db, err := beutelNeu(t, store)
	mussOk(t, err)
	stufeZuruecksetzen(t, db)
	for _, id := range ids {
		setzeRohwert(t, db, "beutel", "daten", id.String(), []byte("neuer wert"))
	}
	abgelehnt(t, store, "daten", "Daten", ids[0])
}

// Eine frühere Version konnte neben ersten Geheimtexten nur die Freigabe hinterlassen, ohne Fortschritt.
func TestEncryptFieldsUnterbrochenOhneFortschrittLaeuftWeiter(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ids := beutelAlt(t, store, 3)
	weiter := haltBeutel(t, store, ids[1])
	db, err := beutelNeu(t, store)
	if err == nil {
		t.Fatal("Halt blieb ohne Wirkung")
	}
	mustExec(t, db, `DELETE FROM ormpp_migration_progress WHERE step LIKE 'encrypt:%'`)
	weiter(db)
	_, err = beutelNeu(t, store)
	mussOk(t, err)
}
