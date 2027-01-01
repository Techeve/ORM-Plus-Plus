package orm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"
)

// ImportAkte verweist auf ein CRUD-Model, ein ES-Model und sich selbst.
type ImportAkte struct {
	ID      ID  `orm:"pk"`
	Tresor  *ID `orm:"ref=Vault"`
	Vorgang *ID `orm:"ref=Ticket"`
	Eltern  *ID `orm:"ref=ImportAkte"`
}

func pruefDB(t *testing.T, store func() Driver, regions ...RegionDecl) *DB {
	t.Helper()
	db, err := Open(store(), Encryption(StaticKey(testKey(7))))
	mussOk(t, err)
	t.Cleanup(func() { db.Close() })
	Register[Ticket](db, EventSourced(), ticketEvents())
	Register[Vault](db, CRUD())
	Register[ImportAkte](db, CRUD())
	if len(regions) > 0 {
		Topology(db, regions...)
	}
	mussOk(t, db.Migrate(context.Background()))
	return db
}

func pruefTenant(t *testing.T, db *DB) (ID, context.Context) {
	t.Helper()
	info, err := db.Tenants().Create(context.Background(), TenantInfo{Name: "t"})
	mussOk(t, err)
	return info.ID, WithTenant(context.Background(), info.ID)
}

type satz = map[string]any

// sicherung baut einen unterschriebenen Export-Strom des aktuellen Schemastands.
func sicherung(t *testing.T, db *DB, saetze ...satz) []byte {
	t.Helper()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	mussOk(t, enc.Encode(satz{"type": "tenant", "schema_version": db.schemaVersion, "models": db.reg.checksum()}))
	for _, s := range saetze {
		mussOk(t, enc.Encode(s))
	}
	mussOk(t, enc.Encode(satz{"type": "end"}))
	return unterschreiben(t, db, b.Bytes())
}

// unterschreiben ersetzt die Schlusszeile durch die Unterschrift dieser Anlage.
func unterschreiben(t *testing.T, db *DB, strom []byte) []byte {
	t.Helper()
	davor := ohneSchlusszeile(strom)
	var kopf struct{ Data TenantInfo }
	mussOk(t, json.Unmarshal(davor[:bytes.IndexByte(davor, '\n')], &kopf))
	signer, err := db.exportSigner()
	mussOk(t, err)
	digest := sha256.Sum256(davor)
	ende, err := json.Marshal(exportEnd{Type: "end", exportSeal: signer.seal(kopf.Data.ID, digest[:])})
	mussOk(t, err)
	return append(append(bytes.Clone(davor), ende...), '\n')
}

func ereignisSatz(db *DB, agg ID, seq int, typ string, data any) satz {
	full := db.reg.byName["Ticket"].es.fullType(typ, 1)
	return satz{"type": "event", "model": "Ticket", "data": satz{"id": NewID().String(), "type": full,
		"subject": agg.String(), "time": "2026-01-01T00:00:00Z", "data": data, "aggregateseq": seq}}
}

func eroeffnet(db *DB, agg ID) satz {
	return ereignisSatz(db, agg, 1, "ticket.opened", satz{"Title": "x"})
}

func standSatz(agg ID, seq int, state any) satz {
	return satz{"type": "snapshot", "model": "Ticket", "data": satz{"aggregate_id": agg.String(),
		"aggregate_seq": seq, "taken_at": "2026-01-01T00:00:00Z", "state": state}}
}

func akteSatz(a ImportAkte) satz { return satz{"type": "row", "model": "ImportAkte", "data": a} }

func importiere(db *DB, tenant ID, strom []byte) error {
	return db.Tenants().Import(context.Background(), tenant, bytes.NewReader(strom))
}

func zaehle(t *testing.T, db *DB, table string, tenant ID) (n int) {
	t.Helper()
	mussOk(t, db.q().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM "`+table+`" WHERE tenant_id = ?`, tenant.String()).Scan(&n))
	return n
}

func unveraendert(t *testing.T, db *DB, tenant ID) {
	t.Helper()
	info, err := db.Tenants().Get(context.Background(), tenant)
	mussOk(t, err)
	if info.Status != "active" {
		t.Errorf("Status %q, erwartet active", info.Status)
	}
	for _, table := range []string{"ticket", "ticket_events", "ticket_snapshots", "import_akte", "vault"} {
		if n := zaehle(t, db, table, tenant); n != 0 {
			t.Errorf("%s: %d Zeilen nach abgelehntem Import", table, n)
		}
	}
}
