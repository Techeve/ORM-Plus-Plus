---
title: Fehler
description: Alle Sentinel-Fehler, mit errors.Is prüfbar.
sidebar:
  order: 3
---

Alle Fehler sind mit `errors.Is` prüfbare Sentinel-Werte.

| Fehler | Bedeutung |
|---|---|
| `orm.ErrNotFound` | Datensatz/Aggregat existiert nicht (im Tenant-/Geo-Scope) |
| `orm.ErrNoTenant` | Context ohne Tenant (fail-closed) |
| `orm.ErrUnknownTenant` | Tenant-ID existiert nicht im Register oder ist archiviert |
| `orm.ErrRequiredField` | required-Feld nicht gesetzt (Zero-Value beim Insert oder ersten `Append`; leer bei `Update`, `UpdateSet` oder `Append`; leerer Pflichtverweis beim Import) |
| `orm.ErrInvalidReference` | ref-Ziel existiert nicht oder gehört zu einem anderen Tenant; Verweise im Kreis bei `InsertMany` |
| `orm.ErrReferenceInUse` | Löschen verweigert: Datensatz wird noch referenziert |
| `orm.ErrInvalidValue` | Wert außerhalb der enum-Wertemenge, nicht speicherbar (Jahr außerhalb 0–9999, `NaN`, `±Inf`, `uint64` über `MaxInt64`), unpassend zum Feldtyp bei `UpdateSet`; gespeicherte Zahl, die beim Lesen nicht in den Feldtyp passt; negatives `Limit`/`Offset`; Text mit NUL-Byte oder ungültigem UTF-8, über den Grenzen für indexierten Text, JSON-Zahlen, `In` und Muster |
| `orm.ErrUniqueConflict` | Unique verletzt (mit Topologie [je Region](/guides/geo/)) oder ID gehört einem anderen Tenant; beim Umbau auch eine Zielzeile, die nicht aus der Alt-Zeile stammt |
| `orm.ErrRequiresTx` | Operation (z. B. GetForUpdate) außerhalb einer Transaktion |
| `orm.ErrTenantNotArchived` | Purge auf einen nicht archivierten Tenant |
| `orm.ErrTenantNotEmpty` | `Import` in einen aktiven Tenant, der noch Daten hält |
| `orm.ErrImportIncomplete` | Tenant aus einem abgebrochenen Import (Schreiben, `Export` und `Activate`); Strom ohne Schlusszeile |
| `orm.ErrInvalidExport` | Export-Strom ist fehlerhaft, verändert, ohne prüfbare Unterschrift (ohne `orm.AllowUnsigned()`) oder ein Satz ist größer als 64 MiB |
| `orm.ErrTenantBusy` | Für den Tenant läuft schon ein `Import`, `Purge` oder `MoveTenant` (auch bei `Activate`) |
| `orm.ErrExportSchemaMismatch` | Export von einem anderen Schemastand (ohne `AllowSchemaDrift`) |
| `orm.ErrUnknownEventType` | Event-Typ hier nicht deklariert (beim Import auch ohne vollständige Upcaster-Kette); `Migrate` bei gespeicherten Ereignissen [unter anderem Präfix](/guides/event-sourcing/) |
| `orm.ErrNoGeo` | Mehr-Regionen-Topologie, aber kein Daten-Geo im Context |
| `orm.ErrRegionNotActive` | Genannte Region gehört nicht zur Topologie (`WithGeo`, `ReplicateTo`, `SetGeo`, `MoveTenant`); `RemoveRegion` auf eine nicht registrierte Region |
| `orm.ErrRegionHasData` | `RemoveRegion` auf eine Region, die noch Zeilen hält; `MoveTenant`, wenn nach seinen Durchgängen noch Zeilen außerhalb des Ziels liegen |
| `orm.ErrPlacementNotFound` | `Placement(...)` benennt einen Tablespace, den es im Backend nicht gibt |
| `orm.ErrPlacementMismatch` | Partition liegt nicht im deklarierten Tablespace (Umbindung ist Betriebsaktion) |
| `orm.ErrVersionConflict` | Optimistisches Locking: CRUD-version oder Aggregat-Version veraltet, auch wenn das Event-Log kürzer oder ersetzt ist |
| `orm.ErrWaitTimeout` | WaitFor-Frist abgelaufen, Projektion hing hinterher |
| `orm.ErrSchemaDrift` | Modelle geändert ohne SchemaVersion-Erhöhung |
| `orm.ErrMigrationPending` | Operation erfordert abgeschlossene Migration, auch `FinalizeMigration` mit offenen Änderungen und ein Umzug während eines `ReplaceModel`; ein Export, während dessen eine Tabelle umgebaut wurde |
| `orm.ErrUnboundCiphertext` | Verschlüsselter Wert ohne Bindung, wo nur noch [gebundene gelten](/guides/encryption/#werte-an-ihre-zeile-gebunden), oder leere Zelle unter `orm.RequireBound()` |
| `orm.ErrIntegrity` | Zeile eines `Verified`-Models wurde außerhalb von ORM++ verändert oder trägt keinen gültigen Prüfwert; ein Primärschlüssel kommt mehrfach vor; Zeilen, die `SealExisting` nicht versiegeln kann |
| `orm.ErrReadOnlyReplica` | Veraltet: wird nie geliefert, es gibt keine lesenden Kopien |
