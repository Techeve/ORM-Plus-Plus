package orm

import (
	"context"
	"testing"
)

// Auf partitionierten Tabellen ist der Primärschlüssel nur je Region eindeutig.
// Dieselbe ID bei zwei Mandanten darf keine Änderung des einen zum anderen
// tragen. SQLite kann so eine ID nicht halten.

type MrAkte struct {
	ID     ID `orm:"pk"`
	Status string
}

type MrNotiz struct {
	ID     ID `orm:"pk"`
	Status string
	Geheim string `orm:"encrypted"`
}

type MrSiegel struct {
	ID     ID `orm:"pk"`
	Status string
}

type MrAnhang struct {
	ID   ID `orm:"pk"`
	Akte ID `orm:"ref=MrAkte,ondelete=cascade"`
}

type MrVermerk struct {
	ID     ID `orm:"pk"`
	Anhang ID `orm:"ref=MrAnhang,ondelete=cascade"`
}

type MrLink struct {
	ID   ID  `orm:"pk"`
	Akte *ID `orm:"ref=MrAkte,ondelete=setnull"`
}

type MrBeleg struct {
	ID   ID  `orm:"pk"`
	Akte *ID `orm:"ref=MrAkte,ondelete=setnull"`
}

type MrArt struct {
	ID   ID `orm:"pk"`
	Name string
}

type MrZweig struct {
	ID  ID `orm:"pk"`
	Art ID `orm:"ref=MrArt,ondelete=cascade"`
}

type MrMarke struct {
	ID  ID  `orm:"pk"`
	Art *ID `orm:"ref=MrArt,ondelete=setnull"`
}

type MrBlatt struct {
	ID    ID `orm:"pk"`
	Zweig ID `orm:"ref=MrZweig,ondelete=cascade"`
}

// zweiMandanten: a liegt in eu-central, b in na. Die Kontexte zum Schreiben
// tragen ihre Region, zum Ändern fehlt sie — so gilt jede Anweisung überall.
type zweiMandanten struct {
	db       *DB
	a, b     context.Context
	inA, inB context.Context
}

func mandantenDB(t *testing.T, mitSiegel bool) zweiMandanten {
	t.Helper()
	db := syncOpen(t, newTestStore(t), syncRegionen, func(db *DB) {
		db.opts.keys = StaticKey(testKey(1))
		Register[MrAkte](db, CRUD())
		Register[MrNotiz](db, CRUD())
		Register[MrSiegel](db, CRUD(), Verified())
		Register[MrAnhang](db, CRUD())
		Register[MrVermerk](db, CRUD())
		Register[MrLink](db, CRUD())
		Register[MrArt](db, CRUD(), TenantFree())
		Register[MrZweig](db, CRUD())
		Register[MrBlatt](db, CRUD())
		if mitSiegel {
			Register[MrBeleg](db, CRUD(), Verified())
			Register[MrMarke](db, CRUD(), Verified())
		}
	})
	mussOk(t, db.Migrate(context.Background()))
	if !partitioniert(db) {
		t.Skip("dieselbe ID in zwei Regionen gibt es nur auf partitionierten Tabellen")
	}
	m := zweiMandanten{db: db}
	for _, z := range []struct {
		ctx, in *context.Context
		name    string
		region  string
	}{{&m.a, &m.inA, "A", "eu-central"}, {&m.b, &m.inB, "B", "na"}} {
		info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: z.name})
		mussOk(t, err)
		*z.ctx = WithTenant(context.Background(), info.ID)
		*z.in = WithGeo(*z.ctx, z.region)
	}
	return m
}

func legeAn[T any](t *testing.T, db *DB, ctx context.Context, e *T) {
	t.Helper()
	mussOk(t, Repo[T](db).Insert(ctx, e))
}

func TestGleicheIDAendertNurDenEigenen(t *testing.T) {
	t.Parallel()
	m := mandantenDB(t, false)
	id := NewID()
	legeAn(t, m.db, m.inA, &MrNotiz{ID: id, Status: "a", Geheim: "von a"})
	legeAn(t, m.db, m.inB, &MrNotiz{ID: id, Status: "b", Geheim: "von b"})
	legeAn(t, m.db, m.inA, &MrSiegel{ID: id, Status: "a"})
	legeAn(t, m.db, m.inB, &MrSiegel{ID: id, Status: "b"})

	n, err := Query[MrNotiz](m.db, m.b).UpdateSet(Set("Geheim", "neu"))
	if err != nil || n != 1 {
		t.Errorf("verschlüsselt: %d %v", n, err)
	}
	n, err = Query[MrSiegel](m.db, m.b).UpdateSet(Set("Status", "neu"))
	if err != nil || n != 1 {
		t.Errorf("versiegelt: %d %v", n, err)
	}
	if got, err := Repo[MrNotiz](m.db).Get(m.a, id); err != nil || got.Geheim != "von a" {
		t.Errorf("Notiz von a: %+v %v", got, err)
	}
	if got, err := Repo[MrSiegel](m.db).Get(m.a, id); err != nil || got.Status != "a" {
		t.Errorf("Siegel von a: %+v %v", got, err)
	}
}

// Jede Art zu löschen bleibt samt allen ondelete-Regeln im eigenen Mandanten.
func TestGleicheIDLoeschtNurDenEigenen(t *testing.T) {
	t.Parallel()
	for name, loeschen := range map[string]func(db *DB, ctx context.Context, id ID) error{
		"Delete": func(db *DB, ctx context.Context, id ID) error { return Repo[MrAkte](db).Delete(ctx, id) },
		"Query.Delete": func(db *DB, ctx context.Context, id ID) error {
			_, err := Query[MrAkte](db, ctx).Where(Eq("ID", id)).Delete()
			return err
		},
	} {
		for variante, mitSiegel := range map[string]bool{"einfach": false, "versiegelt": true} {
			t.Run(name+" "+variante, func(t *testing.T) {
				t.Parallel()
				m := mandantenDB(t, mitSiegel)
				akte, anhang, vermerk, link, beleg := NewID(), NewID(), NewID(), NewID(), NewID()
				legeAn(t, m.db, m.inA, &MrAkte{ID: akte})
				legeAn(t, m.db, m.inA, &MrAnhang{ID: anhang, Akte: akte})
				legeAn(t, m.db, m.inA, &MrVermerk{ID: vermerk, Anhang: anhang})
				legeAn(t, m.db, m.inA, &MrLink{ID: link, Akte: &akte})
				if mitSiegel {
					legeAn(t, m.db, m.inA, &MrBeleg{ID: beleg, Akte: &akte})
				}
				// b: dieselbe Akte und, unter eigener Akte, derselbe Anhang.
				legeAn(t, m.db, m.inB, &MrAkte{ID: akte})
				legeAn(t, m.db, m.inB, &MrAnhang{ID: anhang, Akte: akte})

				mussOk(t, loeschen(m.db, m.b, akte))

				mussLesen[MrAkte](t, m.db, m.a, akte)
				mussLesen[MrAnhang](t, m.db, m.a, anhang)
				mussLesen[MrVermerk](t, m.db, m.a, vermerk)
				if got := mussLesen[MrLink](t, m.db, m.a, link); got.Akte == nil {
					t.Error("Verweis von a geleert")
				}
				if mitSiegel {
					if got := mussLesen[MrBeleg](t, m.db, m.a, beleg); got.Akte == nil {
						t.Error("versiegelter Verweis von a geleert")
					}
					ohneFunde(t, m.db)
				}
				if n, err := Query[MrAnhang](m.db, m.b).Count(); err != nil || n != 0 {
					t.Errorf("Anhang von b: %d %v", n, err)
				}
			})
		}
	}
}

// Ein Ziel ohne Mandant nimmt die Kinder aller mit, aber nur diese.
func TestGleicheIDUnterGemeinsamemZiel(t *testing.T) {
	t.Parallel()
	for name, mitSiegel := range map[string]bool{"einfach": false, "versiegelt": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := mandantenDB(t, mitSiegel)
			art, andere := &MrArt{Name: "weg"}, &MrArt{Name: "bleibt"}
			eu := WithGeo(context.Background(), "eu-central")
			legeAn(t, m.db, eu, art)
			legeAn(t, m.db, eu, andere)
			zweig, blatt := NewID(), NewID()
			legeAn(t, m.db, m.inA, &MrZweig{ID: zweig, Art: art.ID})
			legeAn(t, m.db, m.inB, &MrZweig{ID: zweig, Art: andere.ID})
			legeAn(t, m.db, m.inB, &MrBlatt{ID: blatt, Zweig: zweig})

			marke := NewID()
			if mitSiegel {
				legeAn(t, m.db, m.inA, &MrMarke{ID: marke, Art: &art.ID})
				legeAn(t, m.db, m.inB, &MrMarke{ID: marke, Art: &art.ID})
			}

			mussOk(t, Repo[MrArt](m.db).Delete(context.Background(), art.ID))

			if mitSiegel {
				// Get prüft den neuen Hash jeder der beiden Zeilen.
				for _, ctx := range []context.Context{m.a, m.b} {
					if got := mussLesen[MrMarke](t, m.db, ctx, marke); got.Art != nil {
						t.Error("Verweis auf das gelöschte Ziel steht noch")
					}
				}
			}

			mussLesen[MrZweig](t, m.db, m.b, zweig)
			mussLesen[MrBlatt](t, m.db, m.b, blatt)
			if n, err := Query[MrZweig](m.db, m.a).Count(); err != nil || n != 0 {
				t.Errorf("Zweig von a: %d %v", n, err)
			}
		})
	}
}

// Derselbe Mandant mit derselben ID in zwei Regionen: Es trifft nur die Zeile,
// die der Filter gelesen hat.
func TestGleicheIDTrifftNurDieGeleseneRegion(t *testing.T) {
	t.Parallel()
	m := mandantenDB(t, false)
	id := NewID()
	na := WithGeo(m.a, "na")
	for ctx, status := range map[context.Context]string{m.inA: "alt", na: "neu"} {
		legeAn(t, m.db, ctx, &MrNotiz{ID: id, Status: status, Geheim: status})
		legeAn(t, m.db, ctx, &MrSiegel{ID: id, Status: status})
		legeAn(t, m.db, ctx, &MrAkte{ID: id, Status: status})
	}
	alt := Eq("Status", "alt")
	n, err := Query[MrNotiz](m.db, m.a).Where(alt).UpdateSet(Set("Geheim", "x"))
	if err != nil || n != 1 {
		t.Errorf("verschlüsselt: %d %v", n, err)
	}
	n, err = Query[MrSiegel](m.db, m.a).Where(alt).UpdateSet(Set("Status", "x"))
	if err != nil || n != 1 {
		t.Errorf("versiegelt: %d %v", n, err)
	}
	if n, err := Query[MrAkte](m.db, m.a).Where(alt).Delete(); err != nil || n != 1 {
		t.Errorf("Delete: %d %v", n, err)
	}
	if got, err := Repo[MrNotiz](m.db).Get(na, id); err != nil || got.Geheim != "neu" {
		t.Errorf("Notiz in na: %+v %v", got, err)
	}
	if got, err := Repo[MrSiegel](m.db).Get(na, id); err != nil || got.Status != "neu" {
		t.Errorf("Siegel in na: %+v %v", got, err)
	}
	mussLesen[MrAkte](t, m.db, na, id)
}
