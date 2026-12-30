package orm

import (
	"context"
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

func wartetAufSperre(db *DB, done <-chan struct{}) {
	frist := time.After(10 * time.Second)
	for {
		var n int
		err := db.q().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM pg_locks w WHERE NOT w.granted AND EXISTS (
			SELECT 1 FROM pg_locks r JOIN pg_class c ON c.oid = r.relation JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE r.pid = w.pid AND n.nspname = current_schema())`).Scan(&n)
		if err == nil && n > 0 {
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
