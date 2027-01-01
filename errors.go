package orm

import "errors"

// Sentinel-Fehler laut doc/API.md, Abschnitt 11. Alle mit errors.Is prüfbar.
var (
	ErrNotFound          = errors.New("orm: nicht gefunden")
	ErrNoTenant          = errors.New("orm: kein Tenant im Context (fail-closed)")
	ErrNoGeo             = errors.New("orm: kein Daten-Geo im Context bei Mehr-Regionen-Topologie")
	ErrRegionNotActive   = errors.New("orm: Region unbekannt oder nicht aktiv")
	ErrPlacementNotFound = errors.New("orm: deklariertes Placement existiert im Backend nicht")
	ErrPlacementMismatch = errors.New("orm: Partition liegt nicht im deklarierten Placement")
	ErrRegionHasData     = errors.New("orm: Region hält noch Daten")
	ErrUniqueConflict    = errors.New("orm: Unique-Constraint verletzt")
	ErrVersionConflict   = errors.New("orm: Versionskonflikt (optimistisches Locking)")
	ErrWaitTimeout       = errors.New("orm: WaitFor-Frist abgelaufen")
	ErrSchemaDrift       = errors.New("orm: Modelle geändert ohne SchemaVersion-Erhöhung")
	ErrMigrationPending  = errors.New("orm: Migration nicht abgeschlossen")
	ErrUnboundCiphertext = errors.New("orm: verschlüsselter Wert ist nicht an seine Zeile gebunden")
	ErrIntegrity         = errors.New("orm: Zeile wurde außerhalb von ORM++ verändert")
	// Deprecated: ORM++ liefert diesen Fehler nie, es gibt keine lesenden Kopien.
	ErrReadOnlyReplica   = errors.New("orm: Schreibzugriff auf Replikat (WriteHomeOnly)")
	ErrUnknownTenant     = errors.New("orm: Tenant existiert nicht oder ist archiviert")
	ErrRequiredField     = errors.New("orm: required-Feld nicht gesetzt")
	ErrInvalidReference  = errors.New("orm: Referenzziel existiert nicht oder fremder Tenant")
	ErrReferenceInUse    = errors.New("orm: Datensatz wird noch referenziert")
	ErrInvalidValue      = errors.New("orm: unzulässiger Wert")
	ErrRequiresTx        = errors.New("orm: Operation nur innerhalb einer Transaktion")
	ErrTenantNotArchived = errors.New("orm: Purge erfordert archivierten Tenant")

	ErrTenantNotEmpty       = errors.New("orm: Import erfordert einen leeren oder archivierten Tenant")
	ErrImportIncomplete     = errors.New("orm: Tenant ist unvollständig — Import abgebrochen, erneut importieren")
	ErrExportSchemaMismatch = errors.New("orm: Export stammt von einem anderen Schemastand")
	ErrUnknownEventType     = errors.New("orm: Event-Typ ist in dieser Anlage nicht deklariert")
	ErrTenantBusy           = errors.New("orm: für den Tenant läuft bereits ein Import oder Purge")
	ErrInvalidExport        = errors.New("orm: Export-Strom ist fehlerhaft")
)
