---
title: Modelle deklarieren
description: Structs registrieren, Tags, Scope- und Geo-Optionen, Referenzen.
sidebar:
  order: 1
---

Ein Modell ist ein Go-Struct mit Tags. Die Registrierung passiert beim Start,
vor `Migrate`. Die Registry validiert das Struct und kompiliert den
Mapping-Plan einmalig (keine Reflection im Hot Path).

```go
func Register[T any](db *DB, mode ModelMode, opts ...ModelOption)

orm.CRUD()          // klassische Persistenz
orm.EventSourced()  // Event Sourcing (Struct bettet orm.Aggregate ein)
```

## Struct-Tags

```go
type ProviderAccount struct {
	ID        orm.ID    `orm:"pk"`
	Name      string    `orm:"index"`
	Email     string    `orm:"unique"`
	Labels    []string  `orm:"json"`
	Version   int64     `orm:"version"`      // optimistisches Locking
	CreatedAt time.Time `orm:"autocreate"`
	UpdatedAt time.Time `orm:"autoupdate"`
	Notes     string    `orm:"deprecated"`   // markiert, fällt bei Finalisierung
}
```

| Tag | Bedeutung |
|---|---|
| `pk` | Primärschlüssel (genau einer; `orm.ID` ist UUIDv7) |
| `index` | Sekundärindex; in tenant-gebundenen Models steht `tenant_id` vorn |
| `prefix` | Index für die Suche nach Wortanfang (`orm.Prefix`); nur `string`-Felder |
| `unique` | Eindeutig pro Tenant: Index mit `tenant_id` vorn; mit Topologie [je Region](/guides/geo/) |
| `json` | Verschachtelte Werte als JSON(B)-Spalte |
| `version` | Spalte für optimistisches Locking bei `Update` |
| `autocreate`, `autoupdate` | Zeitstempel-Pflege durch die Engine |
| `ref=Model[,ondelete=…]` | Referenz auf ein anderes Model |
| `enum=a\|b\|c` | Wertemenge für String-Felder (CHECK nativ, Engine-Prüfung überall); leer nur mit `""` in der Menge oder mit `default` |
| `default=…` | Default, wenn das Feld beim Anlegen den Zero-Value hat |
| `encrypted` | Feld wird verschlüsselt gespeichert |
| `immutable` | Write-once: nach dem Insert unveränderlich |
| `required` | Muss beim Insert gesetzt sein (Zero-Value ⇒ `ErrRequiredField`) und darf auch später nicht leer werden |
| `deprecated` | Feld ist zur Entfernung markiert (Expand/Contract) |
| `-` | Feld wird nicht persistiert |

**NULL-Fähigkeit** ergibt sich aus dem Go-Typ: Nicht-Pointer-Felder sind
`NOT NULL`, Pointer-Felder (`*string`, `*time.Time`) erlauben `NULL`. Wird aus
einem Pflichtfeld später ein Zeiger oder bekommt `enum` weitere Werte,
[lockert `Migrate` die Spalte](/guides/migration/#deklaration).
`tenant_id` und die Geo-Spalten deklariert man **nicht** — sie sind implizit
in jeder Tabelle vorhanden und werden über den Context gesteuert.

Nicht speichern lassen sich Zeiten mit einem Jahr außerhalb 0–9999 (UTC),
`NaN`, `±Inf` und `uint64` über `math.MaxInt64` (`ErrInvalidValue`). Das gilt
auch für Text mit NUL-Byte oder ungültigem UTF-8, für JSON mit `\u0000` oder
tiefer als 1000 Ebenen und für doppelte Schlüssel in neu geschriebenem JSON,
ebenso für Zeiten in JSON mit Sekunden in der Zonenverschiebung (etwa Ortszeit
vor 1900, vorher nach UTC wandeln).
Passt ein gespeicherter Wert nicht in den Zahlentyp des Feldes, endet auch das
Lesen mit `ErrInvalidValue`.

**Grenzen:** Indexierter Text fasst je Index höchstens 1500 Byte (Felder in
`index`, `unique`, `prefix` und zusammengesetzten Indizes, `encrypted` zählt
nicht). JSON-Zahlen müssen in `float64` passen und haben ausgeschrieben höchstens
400 Stellen. Ein vorhandener Wert darüber darf stehen bleiben, solange er sich
nicht ändert.

## Was Migrate ablehnt

- ein eingebettetes Struct mit exportierten Feldern (außer `orm.Aggregate`):
  Felder direkt ins Model schreiben, als benanntes Feld mit `orm:"json"` führen
  oder mit `orm:"-"` ausnehmen
- andere eingebettete Werte (`Email`, `time.Time`, ein Interface) und nicht
  exportierte Felder mit `orm`-Tag: als benanntes, exportiertes Feld schreiben
- ein Feld auf einer Spalte der Engine (`geo`, `tenant_id`, bei `GeoFlexible`
  `geo_replicas`, auch in ES-Models) oder auf der Suchspalte `<spalte>_lookup`
  eines `lookup`-Felds
- `orm.Unique`/`orm.Index` ohne Felder, mit unbekanntem Feld oder über ein
  `encrypted`-Feld ohne `lookup`
- Modelle, die dieselbe Tabelle beanspruchen, auch über Nebentabellen
  (`_events`, `_events_archive`, `_snapshots`) und Partitionen
- Namen, die ORM++ oder die Datenbank selbst benutzt, und gleiche JSON-Namen in
  `json`-Feldern und Event-Payloads: [Namen von Modellen und Feldern](/guides/names/)

## Scope- und Geo-Optionen

```go
orm.TenantFree()   // Model ohne Tenant-Spalte/-Filter (technische Tabellen)

orm.GeoScoped()    // jeder Datensatz in genau einer Region (Default)
orm.GeoGlobal()    // Model in allen Regionen (Stammdaten: Tenants, Nutzer, Pläne)
orm.GeoFlexible()  // Heimatregion pro Datensatz wählbar
```

## Composite-Constraints

```go
orm.Register[Record](db, orm.CRUD(),
	orm.Unique("ProjectID", "Name"),   // Unique über mehrere Spalten
	orm.Index("Status", "CreatedAt"),  // zusammengesetzter Sekundärindex
)
```

Tenant- und Geo-Spalten werden automatisch in Unique-Constraints einbezogen —
Eindeutigkeit gilt pro Tenant, mit Topologie [je Region](/guides/geo/).

## Referenzen

```go
type Document struct {
	ID        orm.ID  `orm:"pk"`
	Title     string  `orm:"required"`
	CreatedBy orm.ID  `orm:"ref=User,immutable,required"`  // Pflicht, unveränderlich
	ProjectID orm.ID  `orm:"ref=Project,ondelete=cascade"` // stirbt mit dem Projekt
	ReviewerID *orm.ID `orm:"ref=User"`                    // optional (Pointer ⇒ NULL)
}
```

Referenzen dürfen nur auf Datensätze **desselben Tenants** zeigen (Ausnahme:
Ziel ist `TenantFree` oder `GeoGlobal`-Stammdaten). `ondelete`:
`restrict` (Default) · `cascade` · `setnull` (nur Pointer-Felder).

Kommt ein Referenzfeld nachträglich zu einer bestehenden Tabelle oder ändert
sich seine Löschregel, rüstet ORM++ keinen Fremdschlüssel nach, sondern setzt
Zielprüfung und Regel selbst durch. Zwei Grenzen: Steht in der Datenbank noch
das strengere `RESTRICT`, bleibt es bei `ErrReferenceInUse`, und vorhandene
verwaiste Verweise bleiben liegen.

Bei ES-Models löst ein Lösch-Ereignis keine `ondelete`-Regel aus. Liegt das
Referenzfeld selbst in einem ES-Model, ändert `ondelete` nur dessen Read-Model,
nicht das Event-Log: Ein späteres Ereignis oder ein Rebuild schreibt wieder, was
im Log steht.

## Feld-Verschlüsselung

Siehe [Verschlüsselung](/guides/encryption/).

## Schutz vor Veränderung

Siehe [Zeilen gegen Veränderung schützen](/guides/integrity/).
