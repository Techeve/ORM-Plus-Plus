package orm

import (
	"context"
	"testing"
)

// Doppelte Schritte teilen sich einen Checkpoint, der zweite liefe nie: Migrate
// meldet das, bevor etwas passiert.
func TestMigrationsschritteEindeutig(t *testing.T) {
	t.Parallel()
	nichts := func(context.Context, Batch) error { return nil }
	ersetzen := ReplaceModel[CustomerV1, Account](func(_ context.Context, old CustomerV1) (Account, error) {
		return Account{Name: old.Name}, nil
	})
	for name, deklarieren := range map[string]func(*DB){
		"BatchScript": func(db *DB) {
			MigrationTo(db, 2, BatchScript("n", nichts))
			MigrationTo(db, 2, BatchScript("n", nichts))
		},
		"ReplaceModel":  func(db *DB) { MigrationTo(db, 2, ersetzen, ersetzen) },
		"EncryptFields": func(db *DB) { MigrationTo(db, 2, EncryptFields[Account]("Name"), EncryptFields[Account]("Name")) },
		"Version 0":     func(db *DB) { MigrationTo(db, 0, BatchScript("n", nichts)) },
		"Version -1":    func(db *DB) { MigrationTo(db, -1, BatchScript("n", nichts)) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, err := startDB(t, newTestStore(t), func(db *DB) {
				Register[Account](db, CRUD())
				deklarieren(db)
			})
			if err == nil {
				t.Fatal("Migrate nimmt die Schritte an")
			}
			if cols, err := db.dial.tableColumns(db.q(), "account"); err != nil || len(cols) != 0 {
				t.Fatalf("trotzdem begonnen: %v %v", cols, err)
			}
		})
	}
}
