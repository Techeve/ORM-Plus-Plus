package orm

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type SperrAkte struct {
	ID     ID `orm:"pk"`
	Status string
}

type SperrBlatt struct {
	ID   ID  `orm:"pk"`
	Akte *ID `orm:"ref=SperrAkte"`
}

type SperrAnhang struct {
	ID   ID `orm:"pk"`
	Akte ID `orm:"ref=SperrAkte,ondelete=cascade"`
}

type SperrVermerk struct {
	ID     ID `orm:"pk"`
	Anhang ID `orm:"ref=SperrAnhang"`
}

// sperrDB braucht Partitionen: Nur dort fehlt der native Fremdschlüssel, und
// nur dort schreiben mehrere Transaktionen nebeneinander.
func sperrDB(t *testing.T) (*DB, context.Context, *SperrAkte) {
	t.Helper()
	db := syncDB(t, newTestStore(t), syncRegionen, func(db *DB) {
		Register[SperrAkte](db, CRUD())
		Register[SperrBlatt](db, CRUD())
		Register[SperrAnhang](db, CRUD())
		Register[SperrVermerk](db, CRUD())
	})
	if !partitioniert(db) {
		t.Skip("Zeilensperren zwischen Transaktionen gibt es nur auf PostgreSQL und YugabyteDB")
	}
	ctx := WithGeo(WithTenant(context.Background(), SingleTenant), "eu-central")
	akte := &SperrAkte{Status: "offen"}
	mussOk(t, Repo[SperrAkte](db).Insert(ctx, akte))
	return db, ctx, akte
}

// nebenOffenerTx führt halten in einer Tx aus und schließt sie erst ab, wenn
// daneben an ihr wartet oder ohne sie fertig wurde.
func nebenOffenerTx(t *testing.T, db *DB, ctx context.Context, halten func(Tx) error, daneben func() error) error {
	t.Helper()
	done := make(chan struct{})
	var errDaneben error
	var once sync.Once
	mussOk(t, db.Tx(ctx, func(tx Tx) error {
		if err := halten(tx); err != nil {
			return err
		}
		once.Do(func() {
			go func() {
				defer close(done)
				errDaneben = daneben()
			}()
			wartetAufSperre(db, done)
		})
		return nil
	}))
	<-done
	return errDaneben
}

func wartetAufSperre(db *DB, done <-chan struct{}) { wartetAufSperren(db, 1, done) }

// wartetAufSperren wartet, bis n Verbindungen dieser Anlage an einer Sperre stehen
// oder done schließt.
func wartetAufSperren(db *DB, n int, done <-chan struct{}) {
	frist := time.After(10 * time.Second)
	for {
		var wartend int
		err := db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pg_locks w WHERE NOT w.granted AND EXISTS (
			SELECT 1 FROM pg_locks r JOIN pg_class c ON c.oid = r.relation JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE r.pid = w.pid AND n.nspname = current_schema())`).Scan(&wartend)
		if err == nil && wartend >= n {
			return
		}
		select {
		case <-done:
			return
		case <-frist:
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Ändert eine andere Transaktion die Treffer, gilt der Filter für den neuen Stand.
func TestQueryDeletePrueftDenFilterNachDerSperre(t *testing.T) {
	t.Parallel()
	db, ctx, akte := sperrDB(t)
	var n int64
	err := nebenOffenerTx(t, db, ctx,
		func(tx Tx) error {
			_, err := Query[SperrAkte](tx, ctx).Where(Eq("ID", akte.ID)).UpdateSet(Set("Status", "behalten"))
			return err
		},
		func() (err error) {
			n, err = Query[SperrAkte](db, ctx).Where(Eq("Status", "offen")).Delete()
			return err
		})
	if err != nil || n != 0 {
		t.Fatalf("Delete: %d %v", n, err)
	}
	if _, err := Repo[SperrAkte](db).Get(ctx, akte.ID); err != nil {
		t.Fatalf("Akte: %v", err)
	}
}

// Ein Verweis, der gerade entsteht, hält das Löschen seines Ziels auf.
func TestNeuerVerweisHaeltDasLoeschenAuf(t *testing.T) {
	t.Parallel()
	for name, schreiben := range map[string]func(tx Tx, ctx context.Context, akte ID, leer *SperrBlatt) error{
		"Insert": func(tx Tx, ctx context.Context, akte ID, _ *SperrBlatt) error {
			return Repo[SperrBlatt](tx).Insert(ctx, &SperrBlatt{Akte: &akte})
		},
		"InsertMany": func(tx Tx, ctx context.Context, akte ID, _ *SperrBlatt) error {
			return Repo[SperrBlatt](tx).InsertMany(ctx, []*SperrBlatt{{Akte: &akte}})
		},
		"Update": func(tx Tx, ctx context.Context, akte ID, b *SperrBlatt) error {
			b.Akte = &akte
			return Repo[SperrBlatt](tx).Update(ctx, b)
		},
		"Upsert": func(tx Tx, ctx context.Context, akte ID, _ *SperrBlatt) error {
			return Repo[SperrBlatt](tx).Upsert(ctx, &SperrBlatt{Akte: &akte})
		},
		"UpdateSet": func(tx Tx, ctx context.Context, akte ID, _ *SperrBlatt) error {
			_, err := Query[SperrBlatt](tx, ctx).UpdateSet(Set("Akte", akte))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx, akte := sperrDB(t)
			leer := &SperrBlatt{}
			mussOk(t, Repo[SperrBlatt](db).Insert(ctx, leer))
			err := nebenOffenerTx(t, db, ctx,
				func(tx Tx) error { return schreiben(tx, ctx, akte.ID, leer) },
				func() error { return Repo[SperrAkte](db).Delete(ctx, akte.ID) })
			if !errors.Is(err, ErrReferenceInUse) {
				t.Fatalf("Delete: %v", err)
			}
		})
	}
}

// Wer auf ein Ziel verweist, das gerade gelöscht wird, geht leer aus. Das gilt
// auch ohne Tx der Anwendung.
func TestVerweisWartetAufDasLoeschen(t *testing.T) {
	t.Parallel()
	for name, schreiben := range map[string]func(db *DB, ctx context.Context, akte ID, leer *SperrBlatt) error{
		"Insert": func(db *DB, ctx context.Context, akte ID, _ *SperrBlatt) error {
			return Repo[SperrBlatt](db).Insert(ctx, &SperrBlatt{Akte: &akte})
		},
		"InsertMany": func(db *DB, ctx context.Context, akte ID, _ *SperrBlatt) error {
			return Repo[SperrBlatt](db).InsertMany(ctx, []*SperrBlatt{{Akte: &akte}})
		},
		"Update": func(db *DB, ctx context.Context, akte ID, b *SperrBlatt) error {
			b.Akte = &akte
			return Repo[SperrBlatt](db).Update(ctx, b)
		},
		"Upsert": func(db *DB, ctx context.Context, akte ID, _ *SperrBlatt) error {
			return Repo[SperrBlatt](db).Upsert(ctx, &SperrBlatt{Akte: &akte})
		},
		"UpdateSet": func(db *DB, ctx context.Context, akte ID, _ *SperrBlatt) error {
			_, err := Query[SperrBlatt](db, ctx).UpdateSet(Set("Akte", akte))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx, akte := sperrDB(t)
			leer := &SperrBlatt{}
			mussOk(t, Repo[SperrBlatt](db).Insert(ctx, leer))
			err := nebenOffenerTx(t, db, ctx,
				func(tx Tx) error { return Repo[SperrAkte](tx).Delete(ctx, akte.ID) },
				func() error { return schreiben(db, ctx, akte.ID, leer) })
			if !errors.Is(err, ErrInvalidReference) {
				t.Fatalf("Schreiben: %v", err)
			}
			if n, err := Query[SperrBlatt](db, ctx).Where(NotNull("Akte")).Count(); err != nil || n != 0 {
				t.Fatalf("verwaist: %d %v", n, err)
			}
		})
	}
}

// Auch die von der Kaskade erfassten Kinder sind gesperrt, bevor geprüft wird.
func TestKaskadeWartetAufNeueVerweise(t *testing.T) {
	t.Parallel()
	db, ctx, akte := sperrDB(t)
	anhang := &SperrAnhang{Akte: akte.ID}
	mussOk(t, Repo[SperrAnhang](db).Insert(ctx, anhang))
	err := nebenOffenerTx(t, db, ctx,
		func(tx Tx) error { return Repo[SperrVermerk](tx).Insert(ctx, &SperrVermerk{Anhang: anhang.ID}) },
		func() error { return Repo[SperrAkte](db).Delete(ctx, akte.ID) })
	if !errors.Is(err, ErrReferenceInUse) {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := Repo[SperrAnhang](db).Get(ctx, anhang.ID); err != nil {
		t.Fatalf("Anhang: %v", err)
	}
}
