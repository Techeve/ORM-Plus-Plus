package orm

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

type DateiAkte struct {
	ID     ID `orm:"pk"`
	Nr     int
	Geheim string
}

func offeneDatei(t *testing.T, path string, version int, register func(*DB), opts ...OpenOption) *DB {
	t.Helper()
	db, err := Open(SQLite(path), opts...)
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	register(db)
	SchemaVersion(db, version)
	mussOk(t, db.Migrate(context.Background()))
	return db
}

func TestNeueSQLiteDateiNurFuerDenEigentuemer(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	neu, alt := filepath.Join(dir, "neu.db"), filepath.Join(dir, "alt.db")
	mussOk(t, os.WriteFile(alt, nil, 0o644))
	mussOk(t, os.Chmod(alt, 0o644))
	register := func(db *DB) { Register[DateiAkte](db, CRUD()) }
	offeneDatei(t, neu, 1, register)
	offeneDatei(t, alt, 1, register)

	for path, want := range map[string]os.FileMode{neu: 0o600, neu + "-wal": 0o600, alt: 0o644} {
		info, err := os.Stat(path)
		mussOk(t, err)
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s: %o, erwartet %o", filepath.Base(path), got, want)
		}
	}
}

// Nach dem Verschlüsseln steht der Klartext nirgends mehr in den Dateien, auch
// nicht aus früher gelöschten oder geänderten Zeilen.
func TestVerschluesselnEntferntKlartextAusDerDatei(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "klartext.db")
	bg := context.Background()
	{
		db := offeneDatei(t, path, 1, func(db *DB) { Register[DateiAkte](db, CRUD()) })
		ctx := WithTenant(bg, SingleTenant)
		var list []*DateiAkte
		for i := range 300 {
			list = append(list, &DateiAkte{Nr: i, Geheim: "KLARTEXT-STRENG-GEHEIM"})
		}
		mussOk(t, Repo[DateiAkte](db).InsertMany(ctx, list))
		db.Close()
	}
	// Frühere Ausgaben ließen Gelöschtes in freien Seiten stehen.
	raw, err := sql.Open("sqlite", path)
	mussOk(t, err)
	raw.SetMaxOpenConns(1)
	for _, stmt := range []string{`PRAGMA secure_delete = 0`, `DELETE FROM datei_akte WHERE nr > 20`} {
		_, err := raw.ExecContext(bg, stmt)
		mussOk(t, err)
	}
	mussOk(t, raw.Close())

	type DateiAkte struct {
		ID     ID `orm:"pk"`
		Nr     int
		Geheim string `orm:"encrypted"`
	}
	offeneDatei(t, path, 2, func(db *DB) {
		Register[DateiAkte](db, CRUD())
		MigrationTo(db, 2, EncryptFields[DateiAkte]("Geheim"))
	}, Encryption(StaticKey(testKey(3))))

	// Die Dateien einer laufenden Anlage, ohne sie vorher zu schließen.
	for _, f := range []string{path, path + "-wal"} {
		data, err := os.ReadFile(f)
		if os.IsNotExist(err) {
			continue
		}
		mussOk(t, err)
		if n := bytes.Count(data, []byte("KLARTEXT")); n > 0 {
			t.Errorf("%s: %d Klartext-Reste", filepath.Base(f), n)
		}
	}
}
