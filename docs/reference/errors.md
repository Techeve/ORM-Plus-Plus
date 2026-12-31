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
| `orm.ErrRequiredField` | required-Feld nicht gesetzt (Zero-Value beim Insert, `nil` oder leer bei `UpdateSet`) |
| `orm.ErrInvalidReference` | ref-Ziel existiert nicht oder gehört zu einem anderen Tenant |
| `orm.ErrReferenceInUse` | Löschen verweigert: Datensatz wird noch referenziert |
| `orm.ErrInvalidValue` | Wert außerhalb der enum-Wertemenge, nicht speicherbar (Jahr außerhalb 0–9999, `NaN`, `±Inf`, `uint64` über `MaxInt64`), unpassend zum Feldtyp bei `UpdateSet`; negatives `Limit`/`Offset` |
| `orm.ErrUniqueConflict` | Unique verletzt (mit Topologie [je Region](/guides/geo/)) oder ID gehört einem anderen Tenant |
| `orm.ErrRequiresTx` | Operation (z. B. GetForUpdate) außerhalb einer Transaktion |
| `orm.ErrTenantNotArchived` | Purge auf einen nicht archivierten Tenant |
| `orm.ErrTenantNotEmpty` | `Import` in einen aktiven Tenant, der noch Daten hält |
| `orm.ErrImportIncomplete` | Tenant aus einem abgebrochenen Import (Schreiben, `Export` und `Activate`); Strom ohne Schlusszeile |
| `orm.ErrInvalidExport` | Export-Strom ist fehlerhaft |
| `orm.ErrTenantBusy` | Für den Tenant läuft schon ein `Import`, `Purge` oder `MoveTenant` (auch bei `Activate`) |
| `orm.ErrExportSchemaMismatch` | Export von einem anderen Schemastand (ohne `AllowSchemaDrift`) |
| `orm.ErrUnknownEventType` | Event im Strom, dessen Typ hier nicht deklariert ist |
| `orm.ErrNoGeo` | Mehr-Regionen-Topologie, aber kein Daten-Geo im Context |
| `orm.ErrRegionNotActive` | Genannte Region gehört nicht zur Topologie (`WithGeo`, `ReplicateTo`, `SetGeo`, `MoveTenant`); `RemoveRegion` auf eine nicht registrierte Region |
| `orm.ErrRegionHasData` | `RemoveRegion` auf eine Region, die noch Zeilen hält; `MoveTenant`, wenn nach seinen Durchgängen noch Zeilen außerhalb des Ziels liegen |
| `orm.ErrPlacementNotFound` | `Placement(...)` benennt einen Tablespace, den es im Backend nicht gibt |
| `orm.ErrPlacementMismatch` | Partition liegt nicht im deklarierten Tablespace (Umbindung ist Betriebsaktion) |
| `orm.ErrVersionConflict` | Optimistisches Locking: CRUD-version oder Aggregat-Version veraltet |
| `orm.ErrWaitTimeout` | WaitFor-Frist abgelaufen, Projektion hing hinterher |
| `orm.ErrSchemaDrift` | Modelle geändert ohne SchemaVersion-Erhöhung |
| `orm.ErrMigrationPending` | Operation erfordert abgeschlossene Migration, auch `FinalizeMigration` mit offenen Änderungen und ein Umzug während eines `ReplaceModel` |
| `orm.ErrUnboundCiphertext` | Verschlüsselter Wert ohne Bindung, wo nur noch [gebundene gelten](/guides/encryption/#werte-an-ihre-zeile-gebunden), oder leere Zelle unter `orm.RequireBound()` |
| `orm.ErrIntegrity` | Zeile eines `Verified`-Models wurde außerhalb von ORM++ verändert oder trägt keinen gültigen Prüfwert |
| `orm.ErrReadOnlyReplica` | Veraltet: wird nie geliefert, es gibt keine lesenden Kopien |
