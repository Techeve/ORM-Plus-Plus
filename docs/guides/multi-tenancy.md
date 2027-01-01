---
title: Multi-Tenancy
description: Tenant im Context, das eingebaute Tenant-Register, DSGVO-Export/Purge.
sidebar:
  order: 5
---

Tenant und Geo sind **Pflicht-Scope jeder Datenoperation** und hängen am
`context.Context` — nie an Funktionssignaturen.

```go
ctx = orm.WithTenant(ctx, tenantID)
ctx = orm.WithGeo(ctx, "eu-central")
```

- Fehlender Tenant ⇒ `orm.ErrNoTenant` (fail-closed). Nichts läuft
  versehentlich tenant-los. Single-Tenant-Apps setzen einmal beim Start einen
  konstanten Tenant (`orm.SingleTenant`).
- Jede Operation — auch `Get`/`Update`/`Delete` per ID — filtert auf den
  Context-Tenant. Ein fremder Tenant per ID verhält sich wie `ErrNotFound`.

## Tenant-Register (eingebaut)

Tenants kommen nicht aus der App — ORM++ bringt sie als System-Model mit
(`GeoGlobal`, damit jede Region lokal validieren kann):

```go
tenants := db.Tenants()

t, err := tenants.Create(ctx, orm.TenantInfo{Name: "ACME GmbH"})   // ID: UUIDv7
t, err  = tenants.Get(ctx, id)
list, err := tenants.List(ctx)
err     = tenants.Archive(ctx, id)   // blockiert neue Schreibvorgänge, Bestand bleibt lesbar
err     = tenants.Activate(ctx, id)  // hebt Archive auf, die Daten bleiben
```

**Tenant-Regeln (nicht abschaltbar):**

1. **Insert-Verifikation:** Jeder `Insert`/`Append` prüft die Context-Tenant-ID
   gegen das Register — unbekannt oder archiviert ⇒ `orm.ErrUnknownTenant`.
   Mehrere Instanzen teilen sich das Register: ein auf einer anderen Instanz
   angelegter Tenant wird beim ersten Zugriff nachgeschlagen (gedrosselt, damit
   erfundene IDs die Datenbank nicht fluten), ein dort archivierter oder
   gelöschter Tenant ist nach spätestens 15 s auch hier gesperrt. Ist die
   Datenbank dann nicht erreichbar, schlägt die Prüfung fehl statt zu raten.
2. **Write-once:** `tenant_id` wird beim Insert gesetzt und ist danach
   unveränderlich. Es gibt keine API, einen Datensatz umzuhängen.
3. **Scope in jeder Operation** — auch per Primärschlüssel.

## DSGVO: Export & Purge

```go
// Vollständiger Datenauszug eines Tenants (JSON Lines, alle Modelle
// inkl. Events, Snapshots und Archiv):
err = tenants.Export(ctx, id, w)

// Recht auf Vergessenwerden: physisches Löschen ALLER Daten des Tenants,
// auch in den Tabellen einer laufenden Migration. Zweistufig: Tenant muss archiviert sein (sonst ErrTenantNotArchived);
// der Vorgang wird auditiert.
err = tenants.Purge(ctx, id)
```

## Sicherung: Import

`Export` allein ist eine Auskunft. Mit `Import` wird daraus eine Sicherung:
der Strom von gestern Nacht macht Tenant X wieder zu Tenant X.

```go
// Ersetzen, nicht mischen: das Ziel muss leer oder archiviert sein.
err = tenants.Archive(ctx, id)
err = tenants.Import(orm.WithGeo(ctx, "eu-central"), id, r)
```

Worauf Verlass ist:

- **Erst prüfen, dann ändern.** Vor der ersten Änderung prüft der Import den
  ganzen Strom, auch für einen leeren Tenant. Scheitert etwas, bleibt der Tenant,
  wie er war. Dafür liest er den Strom zweimal: Ein `io.ReadSeeker` wird
  zurückgespult, jeder andere Strom landet verschlüsselt in einer Datei in
  `os.TempDir()`, die danach wieder verschwindet. `required` erzwingt der Import
  nicht.
- **Unterschrieben.** Mit `orm.Integrity` oder `orm.Encryption` unterschreibt
  `Export` den Auszug. Einen veränderten Auszug lehnt der Import immer ab
  (`ErrInvalidExport`). Einen ohne Unterschrift oder mit unbekanntem Schlüssel,
  etwa eine Sicherung aus einer älteren Version oder einer anderen Anlage, nimmt
  er nur mit `orm.AllowUnsigned()`. Eine Anlage ohne Schlüssel unterschreibt und
  prüft nicht.
- **Ein Satz höchstens 64 MiB.** Größere Zeilen, Events oder Snapshots lehnt der
  Import ab.
- **Einer zur Zeit.** Je Tenant läuft ein Import, `Purge` oder `MoveTenant`,
  sonst `ErrTenantBusy`. Von zwei gleichzeitigen Importen mit denselben IDs
  gelingt höchstens der zuerst fertige. Laufen weitere Instanzen, wartet der
  Import vor dem Schreiben rund 16,5 s.
- **Kein stiller Halb-Zustand.** Während des Imports steht der Tenant auf
  `importing`, jeder Schreibzugriff und `Export` scheitern mit
  `ErrImportIncomplete`. Bricht der Import ab, nachdem er etwas geändert hat,
  bleibt der Status stehen — der Tenant ist erkennbar unvollständig. Ein
  erneuter Import verwirft den Rest und führt zum korrekten Endstand. Ein
  `Archive` während des Imports bleibt gültig.
- **Verweise bleiben im Tenant.** Fehlt ein Ziel ganz, auf das kein
  Fremdschlüssel zeigt (etwa event-sourced, geo-partitioniert oder ein
  nachträglich ergänztes Referenzfeld), wird der Verweis wie im Bestand
  übernommen und im Log als Warnung gemeldet.
- **Reaktoren warten.** `OnEvent` bekommt die Events erst nach dem Import.
  Solange er läuft, wartet der Reaktor der Region. Reste eines abgebrochenen
  Imports überspringt er.
- **Abgeschnittene Ströme fallen auf.** Der Export endet mit einer
  Schlusszeile; fehlt sie, lehnt der Import ab.
- **Geheimnisse werden neu verschlüsselt** — mit dem aktuellen Schlüssel
  der Zieldatenbank. Ein Import ist damit nebenbei der Weg für einen
  Schlüsselwechsel.
- **Die Gegenwart gewinnt beim Geo.** Es gilt die Heimatregion des Ziels,
  nicht die des Exports; bei mehreren Regionen ist `orm.WithGeo` Pflicht.
  Sonst zerstreute jedes Zurückspielen die Daten wieder über die Regionen.
- **Weiterschreiben geht nahtlos.** Events landen am Ende der Geo-Sequenz
  der Zielregion; Read-Models werden aus ihnen neu projiziert. Snapshots kommen
  nicht aus dem Strom, die legt der Worker an.
- **Fremde Schemastände werden abgelehnt**, nicht still eingespielt
  (`ErrExportSchemaMismatch`) — bewusst zulassen mit
  `orm.AllowSchemaDrift()`. Ältere Ereignisversionen nimmt der Import an, wenn
  eine vollständige Upcaster-Kette zur deklarierten Version führt.

Siehe auch [Geo-Partitionierung](/guides/geo/).
