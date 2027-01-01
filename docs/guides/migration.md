---
title: Schema-Versionen & Migration
description: Expand/Contract mit Dual-Write — Migration ohne Ausfall.
sidebar:
  order: 4
---

## Deklaration

```go
orm.SchemaVersion(db, 3)   // Schema-Version, die diese App-Ausgabe erwartet

orm.MigrationTo(db, 3,     // Schritte von 2 nach 3; ältere MigrationTo bleiben im Code
	orm.ReplaceModel[ZoneV2, DNSZone](func(ctx, old ZoneV2) (DNSZone, error) {
		return DNSZone{ /* Umbau */ }, nil
	}),
	orm.BatchScript("normalize-records", func(ctx, b orm.Batch) error {
		// b liefert Zeilen häppchenweise; Checkpoint verwaltet die Engine
		return nil
	}),
)
```

- **Additive Änderungen** (neue Spalte/Index/Model) brauchen keinen Schritt (Auto-Diff).
- **Gelockerte Spalten:** Wird ein Pflichtfeld zum Zeiger oder bekommt `enum`
  weitere Werte oder entfällt, passt `Migrate` die vorhandene Spalte an, ohne
  eigenen Schritt. Verschärft wird nie: In der Datenbank gelten die bisherigen
  und die neuen Werte. Ältere Instanzen können danach `NULL` oder neue Werte
  lesen. Bei großen Tabellen Sperren einplanen: SQLite baut die Tabelle in einer
  Transaktion neu (Schreibsperre, zusätzlicher Platz), PostgreSQL prüft beim
  Erweitern eines `enum` alle Zeilen und sperrt die Tabelle so lange.
- **Indizes** gleicht ORM++ nach jedem Start ab, ohne Schreibzugriffe anzuhalten; die Tags `index`, `unique` und `prefix` brauchen keine neue `SchemaVersion`. Stand: `Health().Indexes`.
- **Entfallende Felder** werden mit `deprecated` markiert, nie automatisch gelöscht.
- **Drift-Schutz:** Modelle geändert ohne Versions-Erhöhung ⇒ Startfehler (Checksum).
- **Vorab geprüft:** `SchemaVersion` und `MigrationTo` beginnen bei 1. Eine
  kleinere Version, ein doppelter Schritt oder eine neue Nicht-Pointer-Spalte mit `enum` ohne
  `default` und ohne `""` in der Menge auf einer Tabelle mit Zeilen lassen
  `Migrate` scheitern, bevor es etwas ändert.

## Umbau mit ReplaceModel

Die Transformation läuft im Backfill und für jede spätere Änderung der alten
Generation. Tenant und Region bleiben, ebenso die ID, wenn die Transformation
keine setzt. `required`, `enum` und Verweise gelten im Tenant der Zeile.

Lehnt das neue Model eine Zeile ab (Fehler oder Panik der Transformation,
Pflichtfeld, `enum`, Verweis oder ein anderer Fehler an ihren Daten), wird sie
[zurückgestellt](#zurückgestellte-änderungen): `Migrate` läuft durch und warnt,
`FinalizeMigration` endet mit `ErrMigrationPending`, solange welche bleiben.
Scheitern gleich die ersten zehn Zeilen, bricht `Migrate` ab, ebenso immer, wenn
ein Schlüssel fehlt. Die Meldung nennt Tabelle und Primärschlüssel; hat das alte
Model `encrypted`-Felder, nennt sie nur die Art des Fehlers.

Bis `FinalizeMigration` sind Umzüge gesperrt: `MoveTenant` und ein `SetGeo`, das
etwas verlegen müsste, liefern `ErrMigrationPending`
([Geo-Partitionierung](/guides/geo/#umzug-in-eine-andere-region)).

Setzt die Transformation eine eigene ID, merkt sich ORM++ die Zuordnung zur
Alt-Zeile. Spätere Änderungen und Löschungen treffen so dieselbe Zeile. Ein
`version`-Wert der Transformation gilt nur beim Anlegen.

Liegt unter der ID schon eine Zielzeile, die nicht aus dieser Alt-Zeile stammt,
ist das `ErrUniqueConflict` und die Zeile wird zurückgestellt. Trägt ein Tenant
dieselbe ID in zwei Regionen, teilen sich beide Zeilen eine Zuordnung, und eine
von beiden kann zurückgestellt werden: solche doppelten IDs vorher bereinigen.

Ist die Alt-Tabelle mit [`orm.Verified`](/guides/integrity/) versiegelt, prüft
der Umbau jede Zeile beim Lesen. Dafür braucht er `orm.Integrity` oder
`orm.Encryption`.

:::caution
Steht eine Migration beim Update der Bibliothek schon im Backfill oder
Dual-Write, gelten die neuen Prüfungen für die schon übertragenen Zeilen nicht.
Mit eigenen IDs fehlt deren Zuordnung, spätere Änderungen der alten Generation
erreichen sie nicht. Eine alte Löschvormerkung ohne Tenant, die sich nicht
eindeutig zuordnen lässt, hält `FinalizeMigration` auf. Solche Migrationen vor
dem Update abschließen.
:::

## Ausführung

```go
err := db.Migrate(ctx)   // Normalfall, idempotent
```

`Migrate` durchläuft die Zustandsmaschine
`idle → expanding → backfill → dual-write → finalizing → idle`:

- **expanding:** additive DDL, global, ein Leader (Lease).
- **backfill:** geo-parallel; Arbeitseinheit ist der Shard `(Schritt, Geo,
  Schlüsselbereich)`, vergeben per Lease nur an Worker **derselben Region**.
  Wiederaufnehmbar, drosselbar.
- **dual-write:** alte Instanzen laufen unverändert weiter; ihre Änderungen
  werden laufend in die neue Struktur nachgezogen, jede genau einmal. Beide
  App-Generationen koexistieren. Ein Löschen wirkt wie `Repository.Delete`.
- **finalizing:** explizit — beendet Dual-Write, entfernt `deprecated`-Felder
  und Alt-Tabellen.

```go
err := db.FinalizeMigration(ctx, 3)
```

Vorbedingung (geprüft): keine lebende Instanz mit älterer Schema-Version im
Register, alle Regionen mit Backfill fertig, alle Änderungen nachgezogen.

## Zurückgestellte Änderungen

Scheitert eine Änderung der alten Generation an ihren Daten, etwa an einem
Fehler oder einer Panik der Transformation, wird sie zurückgestellt und mit
wachsendem Abstand (bis 10 Minuten) erneut versucht. Nur spätere Änderungen
derselben Zeile warten, alle anderen laufen weiter. Das Log meldet Tabelle,
Schlüssel und Fehler, `MigrationStatus` zählt sie in `Deferred`.
`FinalizeMigration` versucht sie sofort erneut und endet mit
`ErrMigrationPending`, solange welche bleiben. Zeilen, die schon beim
[Umbau](#umbau-mit-replacemodel) abgelehnt wurden, warten auf demselben Weg.

## Rollout im Cluster

1. Neue App-Version (SchemaVersion n+1) regionsweise ausrollen — `Migrate`
   schaltet auf `expanding`, dann `backfill`, dann `dual-write`.
2. Alte Instanzen abbauen (Instanzregister leert sich).
3. `FinalizeMigration` — von einem Betriebs-Job oder manuell.

## Beispiel: Batch-Migrationsskript mit eigenem Checkpoint

`BatchScript` selbst legt keine Iterationsstrategie fest — das Skript nutzt
die normalen Query- und Update-APIs und sichert seinen eigenen Fortschritt.
So sieht eine Normalisierung aus, die bei einem Neustart genau dort
weitermacht, wo sie unterbrochen wurde:

```go
orm.MigrationTo(db, 4,
	orm.BatchScript("normalize-email", func(ctx context.Context, b orm.Batch) error {
		zuletzt, err := b.Checkpoint(ctx) // "" beim allerersten Lauf
		if err != nil {
			return err
		}

		var verarbeitet int64
		for konto, err := range orm.Query[ProviderAccount](db, ctx).
			Where(orm.Gt("ID", zuletzt)).
			OrderBy("ID", orm.Asc).
			Iter() {
			if err != nil {
				return err
			}
			normalisiert := strings.ToLower(strings.TrimSpace(konto.Email))
			if normalisiert == konto.Email {
				continue
			}
			if _, err := orm.Query[ProviderAccount](db, ctx).
				Where(orm.Eq("ID", konto.ID)).
				UpdateSet(orm.Set("Email", normalisiert)); err != nil {
				return err
			}
			verarbeitet++
			if verarbeitet%500 == 0 { // alle 500 Zeilen checkpointen, nicht jede einzelne
				if err := b.SaveCheckpoint(ctx, konto.ID.String(), verarbeitet); err != nil {
					return err
				}
			}
		}
		return nil
	}),
)
```

Bricht der Prozess mitten im Lauf ab, findet der nächste Versuch über
`b.Checkpoint(ctx)` die zuletzt gesicherte ID wieder und setzt die
`Where(orm.Gt("ID", zuletzt))`-Bedingung genau dort fort — das Skript muss
dafür nur idempotent aufsetzbar sein, nicht das gesamte Backfill neu
berechnen.
