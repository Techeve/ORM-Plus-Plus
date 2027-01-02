---
title: Namen von Modellen und Feldern
description: Wie Tabellen und Spalten heißen, welche Namen vergeben sind und was Migrate ablehnt.
sidebar:
  order: 2
---

Tabellen und Spalten heißen wie das Model und seine Felder, in Kleinbuchstaben
mit Unterstrichen:

| Go | Datenbank |
|---|---|
| Model `ProviderAccount` | Tabelle `provider_account` |
| Feld `ProjectID` | Spalte `project_id` |
| Feld `APIKey` | Spalte `api_key` |

## SQL-Wörter sind erlaubt

`Order`, `User`, `Group`, `Unique`, `Select` oder `Table` gehen als Model und als
Feld. ORM++ setzt jeden Namen in Anführungszeichen, die Datenbank liest ihn
deshalb nie als Befehl. Nur in eigenem SQL müssen die Anführungszeichen selbst
stehen: `SELECT * FROM "order"`.

## Vergebene Namen

Andere Namen benutzen ORM++ oder die Datenbank schon selbst. `Migrate` prüft das
vor jeder Änderung an der Datenbank und bricht mit einer Meldung ab, die den
Namen und die Abhilfe nennt. Das gilt auf allen Datenbanken gleich: Was auf
SQLite startet, scheitert später nicht auf PostgreSQL an einem Namen.

**Modelle**

| Nicht erlaubt | Beispiel | Warum |
|---|---|---|
| Anfang `Ormpp` als eigenes Wort | `OrmppTenants` | Systemtabellen von ORM++ (`ormpp_…`) |
| Anfang `Pg` als eigenes Wort | `PgClass` | Systemkatalog von PostgreSQL (`pg_…`) |
| Anfang `Sqlite` als eigenes Wort | `SqliteMaster` | für SQLite selbst reserviert (`sqlite_…`) |
| Ende `Ormppneu`, `Ormppweg`, `Vorgeo`, `Vorglobal` | `OrderOrmppneu` | vorläufige Tabellen beim [Umbau](/guides/geo/) von `Order` |

**Modelle neben anderen Modellen**

Tabellen, Indizes und Primärschlüssel teilen sich in der Datenbank einen
Namensraum. Neben einem Model `Order` sind deshalb diese Namen vergeben:

| Nicht erlaubt neben `Order` | Warum |
|---|---|
| `OrderPkey` | Primärschlüssel von `Order` |
| `IxOrder…`, `UxOrder…`, `PxOrder…` | Index von `Order`, wenn es ihn gibt: `IxOrderStatus` bei `Status` mit `index` |
| `OrderGeoDefault`, `OrderGeo<Region>` | Partitionen, sobald eine Topologie deklariert ist |
| `OrderEvents`, `OrderEventsArchive`, `OrderSnapshots`, `OrderEventsGeoDefault` | Nebentabellen, wenn `Order` event-sourced ist; deren Schlüssel und Indizes ebenso |
| ein zweites Model mit derselben Tabelle | `HTTPLog` und `HttpLog` heißen beide `http_log` |

**Felder**

| Nicht erlaubt | Warum |
|---|---|
| `Geo`, `TenantID` (nicht bei `TenantFree`), `GeoReplicas` (bei `GeoFlexible`), `RowMac` (bei `Verified`) | Spalten von ORM++ |
| `ID`, `AggregateSeq` in event-sourced Modellen | Spalten des Read-Models |
| `<Feld>Lookup` neben einem Feld mit `lookup` | Suchspalte des Feldes |
| `Xmin`, `Xmax`, `Cmin`, `Cmax`, `Ctid`, `Tableoid`, `Ybctid` | Systemspalten von PostgreSQL und YugabyteDB |
| zwei Felder mit derselben Spalte | `UserID` und `UserId` heißen beide `user_id` |
| zwei Felder, deren Spalten in den ersten 63 Byte gleich sind | PostgreSQL kürzt dort |

## Namen in JSON

Tragen zwei Felder denselben JSON-Namen, lässt `encoding/json` sie ohne Meldung
weg:

```go
type Kontakt struct {
	Privat string `json:"mail"`
	Firma  string `json:"mail"`
}
```

- **Im Model selbst** fängt ORM++ das ab: Die Felder stehen in eigenen Spalten,
  Export, Import und Snapshots tragen sie gesondert. Die JSON-Ausgabe der
  Anwendung lässt sie weiter weg.
- **In einem Struct hinter `orm:"json"` und in Event-Payloads** gingen die Werte
  schon beim Speichern verloren. `Migrate` lehnt solche Structs ab: JSON-Namen
  ändern oder ein Feld mit `json:"-"` bewusst auslassen. Das gilt auch, wenn ein
  Feld ein gleich benanntes aus einem eingebetteten Struct verdeckt.

## Felder ohne eigenen Namen

ORM++ speichert nur exportierte Felder mit eigenem Namen. Eingebettete Werte und
kleingeschriebene Felder mit `orm`-Tag lehnt `Migrate` ab, damit kein Wert und
keine Regel unbemerkt fehlt:

```go
type User struct {
	ID    orm.ID `orm:"pk"`
	Email Email  `orm:"unique"` // richtig: benanntes Feld
	// Email `orm:"unique"`     // abgelehnt: eingebettet
	// email string `orm:"unique"` // abgelehnt: nicht exportiert
}
```

Erlaubt bleiben `orm.Aggregate`, eingebettete Sperren wie `sync.Mutex` und alles
mit `orm:"-"`.

## Wenn ein Name vergeben ist

Ist die Tabelle neu, das Model oder Feld umbenennen. Hält sie schon Daten, bringt
[`ReplaceModel`](/guides/migration/#umbau-mit-replacemodel) ein CRUD-Model in
eines mit neuem Namen; das alte Struct darf den vergebenen Namen noch tragen.

Ausnahme sind die vorläufigen Tabellen (Ende `_ormppneu`, `_ormppweg`, `_vorgeo`,
`_vorglobal`): Ein Start löscht oder übernimmt sie. Eine eigene Tabelle mit so
einem Namen vorher von Hand umbenennen:
`ALTER TABLE "order_vorgeo" RENAME TO "order_notes"`.
