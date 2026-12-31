package orm

import (
	"bytes"
	"testing"
)

// Ein Stapel der Umstellung ist auch nach Bytes begrenzt, eine Zeile kommt immer durch.
func TestStapelDerUmstellungIstNachBytesBegrenzt(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	beutelAlt(t, store, 3)
	db, err := Open(store(), siegelSchluessel)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Beutel](db, CRUD())
	mustExec(t, db, `UPDATE beutel SET daten = ?`, bytes.Repeat([]byte("x"), batchBytes/2+1))
	ce, err := db.compileEncrypt(EncryptFields[Beutel]("Daten").(*encryptFieldsStep))
	mussOk(t, err)
	ce.guard = encryptGuard{open: map[*field]bool{ce.fields[0]: true}}

	b, err := db.readEncryptBatch(frist(t), ce, nil, 1000)
	mussOk(t, err)
	if b.rows != 1 {
		t.Errorf("%d Zeilen im Stapel", b.rows)
	}
	plain, err := db.stillPlain(frist(t), ce.m, ce.fields[0], 1000)
	mussOk(t, err)
	if !plain {
		t.Error("Spalte nicht als Klartext erkannt")
	}
}
