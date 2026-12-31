package orm

import (
	"context"
	"encoding/json"
	"net"
	"net/url"
	"testing"
)

// nlGen2Verworfen rechnet um und prüft dabei Freitext mit den Parsern der Standardbibliothek.
func nlGen2Verworfen(db *DB) {
	nlGen2(func(_ context.Context, old CustomerV1) (Account, error) {
		var err error
		switch old.Name {
		case "netz":
			_, _, err = net.ParseCIDR(old.City)
		case "adresse":
			_, err = url.Parse(old.City)
		case "anschluss":
			_, _, err = net.SplitHostPort(old.City)
		}
		return Account{Name: old.Name, Address: old.City}, err
	})(db)
}

// nlNurZurueckgestellt: der Nachlauf läuft durch und stellt genau die genannten Zeilen zurück.
func nlNurZurueckgestellt(t *testing.T, db *DB, erwartet int) {
	t.Helper()
	nlNachlauf(t, db)
	st, err := db.MigrationStatus(context.Background())
	mussOk(t, err)
	if st.Deferred != erwartet {
		t.Fatalf("%d zurückgestellt, erwartet %d", st.Deferred, erwartet)
	}
}

func TestNachlaufParseFehlerIstKeinVerbindungsfehler(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1())
	neu := mussStarten(t, store, nlGen2Verworfen)
	netz := &Customer{Name: "netz", City: "10.0.0.0/99"}
	adresse := &Customer{Name: "adresse", City: "http://[::1"}
	anschluss := &Customer{Name: "anschluss", City: "ohne-port"}
	gut := &Customer{Name: "gut"}
	mussEinfuegen(t, alt, ctx, netz, adresse, anschluss, gut)

	nlNurZurueckgestellt(t, neu, 3)

	mussLesen[Account](t, neu, ctx, gut.ID)
}

type NlRohdaten struct {
	ID   ID              `orm:"pk"`
	Name string          `orm:"required"`
	Meta json.RawMessage `orm:"json"`
}

// nlRohdatenGen2 übernimmt den Text der Straße als JSON in ein versiegeltes Model.
func nlRohdatenGen2(db *DB) {
	Register[NlRohdaten](db, CRUD(), Verified())
	SchemaVersion(db, 2)
	MigrationTo(db, 2, ReplaceModel[CustomerV1, NlRohdaten](func(_ context.Context, old CustomerV1) (NlRohdaten, error) {
		return NlRohdaten{Name: old.Name, Meta: json.RawMessage(old.Street)}, nil
	}))
}

func TestNachlaufNichtVersiegelbarerWertHaeltAndereNichtAuf(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	ctx := WithTenant(context.Background(), SingleTenant)
	alt := mussStarten(t, store, kundenGen1(Verified()), siegelSchluessel)
	neu := mussStarten(t, store, nlRohdatenGen2, siegelSchluessel)
	doppelt := &Customer{Name: "doppelt", Street: `{"a":1,"a":2}`}
	riesig := &Customer{Name: "riesig", Street: `{"n":1e9999999999999}`}
	gut := &Customer{Name: "gut", Street: `{}`}
	mussEinfuegen(t, alt, ctx, doppelt, riesig, gut)

	nlNurZurueckgestellt(t, neu, 2)

	mussLesen[NlRohdaten](t, neu, ctx, gut.ID)
}
