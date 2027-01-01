package orm

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Wartungsarbeiten an der Partition einer fremden Region (Index-Umbau, ATTACH,
// VACUUM FULL) sperren sie. Zugriffe der Heimatregion dürfen darauf nicht warten.
// PostgreSQL erwägt ab der sechsten Ausführung je Verbindung einen allgemeinen
// Plan; steht die Region als Parameter darin, sperrt schon das Planen jede
// Partition. Deshalb wiederholt der Test jeden Zugriff unter der Sperre.
func TestSperreInFremderRegionHaeltHeimatNichtAuf(t *testing.T) {
	t.Parallel()
	db, eu, na := geoLesenDB(t)
	if db.dial.name() != "postgres" {
		t.Skip("braucht PostgreSQL (LOCK TABLE auf eine Partition)")
	}
	repo := Repo[GeoFirma](db)
	f := firmen(t, db, eu, "Eins")[0]
	firmen(t, db, na, "Zwei")
	tk := New[Ticket](db)
	if _, err := tk.Append(eu, TicketOpened{Title: "A"}); err != nil {
		t.Fatal(err)
	}
	sperreRegion(t, db, "na")

	for name, zugriff := range map[string]func(context.Context) error{
		"Get":    func(ctx context.Context) error { _, err := repo.Get(ctx, f.ID); return err },
		"Query":  func(ctx context.Context) error { _, err := Query[GeoFirma](db, ctx).Count(); return err },
		"Update": func(ctx context.Context) error { return repo.Update(ctx, f) },
		"Insert": func(ctx context.Context) error { return repo.Insert(ctx, &GeoFirma{Name: NewID().String()}) },
		"Load":   func(ctx context.Context) error { _, err := Load[Ticket](ctx, db, tk.ID()); return err },
		"Append": func(ctx context.Context) error { _, err := tk.Append(ctx, NoteAdded{Note: "x"}); return err },
		"Append in Tx": func(ctx context.Context) error {
			return db.Tx(ctx, func(tx Tx) error {
				in, err := Load[Ticket](ctx, tx, tk.ID())
				if err != nil {
					return err
				}
				_, err = in.Append(ctx, NoteAdded{Note: "y"})
				return err
			})
		},
		"Stream": func(ctx context.Context) error {
			for _, err := range Stream[Ticket](ctx, db) {
				if err != nil {
					return err
				}
			}
			return nil
		},
	} {
		for i := range 12 {
			ctx, cancel := context.WithTimeout(eu, 3*time.Second)
			err := zugriff(ctx)
			if name == "Append in Tx" && err == nil {
				err = tk.Refresh(ctx)
			}
			cancel()
			if err != nil {
				t.Errorf("%s, Durchgang %d: %v", name, i+1, err)
				break
			}
		}
	}
}

// sperreRegion hält jede Partition einer Region exklusiv, bis frei gerufen wird,
// spätestens bis zum Testende.
func sperreRegion(t *testing.T, db *DB, region string) (frei func()) {
	t.Helper()
	tx, err := db.sql.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	frei = func() { _ = tx.Rollback() }
	t.Cleanup(frei)
	rows, err := tx.Query(`SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND tablename LIKE $1`, "%\\_geo\\_"+region)
	if err != nil {
		t.Fatal(err)
	}
	var parts []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, p)
	}
	if err := rows.Err(); err != nil || len(parts) == 0 {
		t.Fatalf("Partitionen von %s: %v (%v)", region, parts, err)
	}
	for _, p := range parts {
		if _, err := tx.Exec(fmt.Sprintf(`LOCK TABLE %q IN ACCESS EXCLUSIVE MODE`, p)); err != nil {
			t.Fatal(err)
		}
	}
	return frei
}
