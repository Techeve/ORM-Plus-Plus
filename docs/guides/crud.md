---
title: CRUD-Modelle
description: Repository, Query-Builder, Batch/Bulk, Transaktionen und Sperren.
sidebar:
  order: 2
---

## Repository

```go
func Repo[T any](h Handle) Repository[T]   // Handle: *DB oder Tx
```

```go
type Repository[T any] interface {
	Insert(ctx, entity *T) error              // füllt pk/autocreate
	InsertMany(ctx, entities []*T, opts ...BatchOption) error
	Get(ctx, id orm.ID) (*T, error)           // ErrNotFound
	GetForUpdate(ctx, id orm.ID) (*T, error)  // nur in Tx (sonst ErrRequiresTx)
	Update(ctx, entity *T) error              // ErrVersionConflict bei `version`
	Upsert(ctx, entity *T) error              // anlegen oder überschreiben
	Delete(ctx, id orm.ID) error
	Query(ctx) QueryBuilder[T]
}
```

```go
accounts := orm.Repo[ProviderAccount](db)

acc := &ProviderAccount{Name: "Cloudflare Prod", Email: "ops@example.org"}
err := accounts.Insert(ctx, acc)   // acc.ID, acc.CreatedAt gefüllt

acc, err = accounts.Get(ctx, acc.ID)
acc.Name = "Cloudflare Production"
err = accounts.Update(ctx, acc)    // Versionskonflikt ⇒ ErrVersionConflict
err = accounts.Delete(ctx, acc.ID)
```

**`Upsert`** legt die Zeile an oder überschreibt die vorhandene mit den
übergebenen Werten, **auch mit leeren**. `default` und `autocreate` gelten nur
beim Anlegen. Was eine vorhandene Zeile in jedem Fall behalten soll, bekommt das
Tag `immutable`. Zwei Ausnahmen: `autocreate`-Felder und `enum`-Felder ohne `""`
in der Menge behalten bei leerem Wert den gespeicherten. Version, Vorgabe- und
`autocreate`-Felder stehen danach so im Objekt, wie sie gespeichert sind. Gehört
die ID einem anderen Tenant, meldet `Upsert` `ErrUniqueConflict`.

`Update` verlangt die `required`-Felder wie `Insert`. Eine neue Zeile beginnt mit
Version 0, ein mitgegebener Wert wird nicht übernommen.

`Delete` und die `ondelete`-Regeln gelten ganz oder gar nicht, auch in einer
eigenen `Tx`, die danach nutzbar bleibt.

## Query-Builder

```go
list, err := accounts.Query(ctx).
	Where(orm.And(
		orm.Like("Name", "Cloud%"),
		orm.Gte("CreatedAt", since),
	)).
	OrderBy("CreatedAt", orm.Desc).
	Limit(20).
	All()
```

Bedingungen: `Eq`, `Ne`, `Gt`, `Gte`, `Lt`, `Lte`, `Like`, `Prefix`, `In`,
`IsNull`, `NotNull`, `And`, `Or`, `Not`. Feldnamen sind die **Go-Feldnamen** des Structs;
unbekannte Felder ⇒ Fehler beim Bauen, nicht zur Laufzeit. Der Tenant-Filter
(und Geo-Scope) wird **immer** automatisch injiziert.

`Eq(feld, nil)` trifft leere Felder, `Ne(feld, nil)` belegte. Die leere Zeit,
die leere ID und `nil`-Bytes speichert ein Zeigerfeld als `NULL`: `Eq`, `Ne` und
`In` behandeln solche Werte dort wie `nil`.

`And()` ohne Bedingung trifft alle Zeilen, `Or()` und `In` ohne Werte treffen
keine. Ein negatives `Limit` oder `Offset` ist ein Fehler (`ErrInvalidValue`).
`In` nimmt höchstens 65535 Werte, `Like`- und `Prefix`-Muster höchstens 1000
Zeichen.

Für die Suche beim Tippen gibt es `orm.Prefix("Name", text)`: Treffer am
Wortanfang, ohne Unterscheidung von Groß- und Kleinschreibung. Mit dem Tag
`orm:"prefix"` trägt ein Index die Suche, solange der Text mit einem
ASCII-Zeichen beginnt. Teiltreffer in der Mitte bleiben bei `Like`.

Weitere Terminatoren: `All()`, `Iter()` (Cursor-Streaming statt Speicher),
`First()`, `Count()`, `Exists()`, `UpdateSet(...)`, `Delete()`.

## Batch & Bulk

```go
err := accounts.InsertMany(ctx, accs)                   // atomar (Default)
err = accounts.InsertMany(ctx, million, orm.Chunked(10_000)) // Chunks je eine Tx

n, err := accounts.Query(ctx).
	Where(orm.Eq("Status", "trial")).
	UpdateSet(orm.Set("Status", "expired"))             // ein Statement

n, err = accounts.Query(ctx).Where(orm.Lt("CreatedAt", cutoff)).Delete()
```

Die **Einfüge-Strategie wählt die Engine**, nicht der Aufrufer: PostgreSQL und
YugabyteDB bekommen bis zu 500 Zeilen je Anweisung, SQLite ein Prepared Statement
je Transaktion. Scheitert `InsertMany` in einer eigenen `Tx`, bleibt nichts davon
zurück. Bei Models mit Verweis auf sich selbst schreibt ORM++ Eltern vor Kindern,
die Reihenfolge im Slice ist egal; Verweise im Kreis werden vor dem ersten
Schreiben abgelehnt (`ErrInvalidReference`). `Limit` und `Offset` gelten nur beim Lesen; mit `UpdateSet`/`Delete` sind
sie ein Fehler. Tenant-, Referenz-, `enum`- und `required`-Prüfungen gelten in
jedem Pfad.

`UpdateSet` und `Delete` ändern alles oder nichts. `UpdateSet` prüft jede
Zuweisung, auch wenn keine Zeile passt: Der Wert muss ohne Verlust in den
Feldtyp passen (sonst `ErrInvalidValue`), `required`, `enum` und Verweise gelten
wie beim Insert. `nil` leert ein Zeigerfeld. Ein `json`-Feld nimmt auch
JSON-Text, der in den Feldtyp gelesen und geprüft wird; `"null"` wirkt wie `nil`.

## Pessimistisches Sperren & Transaktionen

```go
err := db.Tx(ctx, func(tx orm.Tx) error {
	acc, err := orm.Repo[Account](tx).GetForUpdate(ctx, id)  // Zeile gesperrt
	if err != nil { return err }
	acc.Balance -= amount
	return orm.Repo[Account](tx).Update(ctx, acc)
})
```

`SELECT ... FOR UPDATE` auf Postgres/Yugabyte; SQLite emuliert über die
serialisierte Schreib-Connection — verhaltensgleich. Rollback bei
Fehler-Rückgabe oder Panic; verschachtelte `Tx` gibt es nicht —
im Rückruf immer `tx` statt `db` zum Schreiben verwenden.
Event-Appends dürfen in derselben Transaktion mit CRUD-Schreibvorgängen stehen.

**Konflikte werden wiederholt:** Bricht die Datenbank eine Transaktion wegen
eines Schreibkonflikts oder Deadlocks ab (SQLSTATE `40001`/`40P01`, auch beim
Commit), führt `Tx` den Rückruf bis zu zehnmal mit wachsender Wartezeit und
Jitter erneut aus; ein beendeter Kontext bricht sofort ab. **Der Rückruf muss
deshalb idempotent sein** — Mails, externe Aufrufe oder Zähler im Speicher
gehören hinter das `Tx`, nicht hinein. Einzelne Schreibanweisungen außerhalb
einer Transaktion (`Insert`, `Update`, `Delete`, `UpdateSet`) wiederholt
ORM++ bei denselben Fehlern ebenso; scheitern alle Versuche, erhält der
Aufrufer den Datenbankfehler. Kennt ein YugabyteDB-Knoten eine
Schemaänderung noch nicht, dauert die Wiederholung bis zu 15 Sekunden.
