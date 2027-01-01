---
title: Event Sourcing
description: Aggregate, Append, Historie/Zeitreisen, Reaktoren, Upcaster, Snapshots.
sidebar:
  order: 3
---

Ein ES-Model besteht aus: dem Zustand (Struct mit eingebettetem
`orm.Aggregate`), den Event-Payloads und genau einer Pflichtfunktion `Apply`.

```go
type DNSZone struct {
	orm.Aggregate   // bringt ID/Version/Laden/History/… mit

	Name    string   `orm:"index,unique"`
	Records []Record `orm:"json"`
	Status  string   `orm:"index"`
}

// Event-Payloads: reine Daten-Structs, nur das Delta.
type ZoneCreated struct{ Name string }
type RecordAdded struct{ Record Record }
type ZoneDeleted struct{}

// Die einzige Pflicht des Entwicklers — pure Funktion, keine DB-Berührung.
// Sie ist zugleich Projektions-, Rebuild- UND Snapshot-Logik.
func (z *DNSZone) Apply(e orm.Event) error {
	switch ev := e.Payload.(type) {
	case ZoneCreated:  z.Name, z.Status = ev.Name, "active"
	case RecordAdded:  z.Records = append(z.Records, ev.Record)
	case ZoneDeleted:  z.Status = "deleted"
	}
	return nil
}
```

Registrierung mit Event-Namen; der volle CloudEvents-Typ ergibt sich aus
`EventTypePrefix + Name + ".v" + Version`, z. B. `de.techeve.dns.zone.record_added.v1`:

```go
orm.Register[DNSZone](db, orm.EventSourced(),
	orm.Events(
		orm.E[ZoneCreated]("zone.created"),
		orm.E[RecordAdded]("zone.record_added"),
		orm.E[ZoneDeleted]("zone.deleted"),
	),
	orm.SnapshotEvery(200),
)
```

Ohne `orm.EventTypePrefix` ist das Präfix der Paketpfad des Models. Sobald
Ereignisse gespeichert sind, gehört es zu ihnen: Passt es nicht mehr (andere
`EventTypePrefix`, Model in anderem Go-Paket), scheitert `Migrate` mit
`ErrUnknownEventType` und nennt das alte Präfix. `EventTypePrefix` gilt für alle
Modelle. Auch Ereignisnamen nicht ändern.

## Schreiben: Append

```go
zone := orm.New[DNSZone](db)                        // erzeugt ID (UUIDv7)
pos, err := zone.Append(ctx, ZoneCreated{Name: "example.org"})

zone, err := orm.Load[DNSZone](ctx, db, zoneID)     // bestehendes Aggregat
pos, err = zone.Append(ctx, RecordAdded{Record: rec})
```

`Append` hängt Events **atomar** an und erwartet implizit die geladene
Aggregat-Version — kam jemand dazwischen: `ErrVersionConflict` (dann
`Refresh` + erneut). Das gilt auch, wenn das Log inzwischen kürzer, leer oder
ersetzt ist. Die Read-Model-Zeile schreibt `Append` **in derselben
Transaktion** mit: ab dem Commit sieht jede `Query` auf jedem Knoten den
neuen Stand, ohne auf einen Worker zu warten. Jedes `Append` löst danach
die Trigger-Kette aus: eingebaute Projektion (zieht nach, nur vorwärts) →
`OnEvent`-Reaktoren → `Watch`-Streams.

- Ein vergebener `unique`-Wert ist `ErrUniqueConflict`.
- `Apply` bekommt beim Schreiben den gespeicherten Payload, also dasselbe wie
  beim Lesen: Felder mit `json:"-"` und nicht exportierte Felder sind leer.
- Setzt oder ändert ein `Append` ein `ref`-Feld, muss das Ziel im selben Tenant
  existieren (`ErrInvalidReference`). `ondelete` wirkt auf solche Felder nur im
  Read-Model, das Event-Log bleibt unverändert.
- `required` gilt beim ersten `Append` und wenn ein `Append` das Feld leert,
  `enum` für geänderte Werte. Werte aus alten Events bleiben, wie sie sind.
- Scheitert ein `Append` in einer `Tx`, bleibt von ihm nichts zurück und die
  `Tx` bleibt nutzbar.

## Viele Schreiber

Appends verschiedener Aggregate dürfen gleichzeitig laufen. Auf PostgreSQL und
YugabyteDB schreibt ORM++ alle, die während einer laufenden Transaktion
eintreffen, gemeinsam in der nächsten; ein einzelner wartet nicht. Das gilt je
App-Instanz und Region. Muss die gemeinsame Transaktion länger als eine Sekunde
auf eine Sperre warten, schreibt ORM++ den betroffenen Append allein; er wartet
dann, solange der Kontext es erlaubt. Appends innerhalb einer eigenen `Tx` schreiben einzeln
und halten die Region bis zu deren Ende besetzt, also gehören dort keine langen
Arbeiten hinein.

Läuft der Kontext ab, während der Append schon unterwegs ist, kann er trotzdem
im Log landen, wie bei einem Verbindungsabbruch. Das Objekt lädt sich vor dem
nächsten `Append` von selbst neu.

## Lesen: Zustand, Historie, Zeitreisen

```go
zone, err := orm.Load[DNSZone](ctx, db, zoneID)  // aus dem Read-Model (schnell)

// Read-your-writes: auf die eigene Schreibposition warten. Für eine Position
// aus dem eigenen Append kehrt das sofort zurück — die Zeile steht bereits.
zone, err = orm.Load[DNSZone](ctx, db, zoneID, orm.WaitFor(pos, 2*time.Second))

old, err := zone.AtVersion(ctx, 42)   // Zustand nach Event 42
old, err  = zone.AtTime(ctx, ts)      // Zustand zu einem Zeitpunkt
                                      // AtVersion unter 1 ⇒ ErrNotFound

for ev, err := range zone.History(ctx) {  // Event-Strom (Audit) als CloudEvents
	fmt.Println(ev.Sequence, ev.Type, ev.Time, ev.Data)
}
```

## Reaktoren & Live-Streams

**`OnEvent` — der verlässliche Pfad.** Persistent, at-least-once,
checkpointed, lease-koordiniert, rebuildfähig — für abgeleitete Read-Views,
Such-Indizes, Benachrichtigungs-Fanout. Handler müssen **idempotent** sein und
gleichzeitige Aufrufe vertragen: Mit mehreren Regionen stellt jede ihre Events für
sich zu, der Reihe nach nur innerhalb der Region. Ein ungültiges Muster lässt
`StartWorkers` scheitern. Eine Panik im Handler wird zum Fehler, der Checkpoint
bleibt stehen. Passende Reaktoren bekommen auch Ereignistypen, die diese Instanz
nicht deklariert.

Ein Reaktor bekommt mehrere Events in einer Transaktion, jedes mit eigenem
Sicherungspunkt. Scheitert eines, bleiben die davor zugestellt, und der
Checkpoint bleibt vor ihm stehen. Handler lesen und schreiben deshalb über das
übergebene `tx`: Sonst sehen sie nicht, was frühere Events derselben Gruppe
geschrieben haben.

```go
orm.OnEvent[DNSZone](db, "zone.*",
	func(ctx context.Context, ce orm.CloudEvent, tx orm.Tx) error {
		return updateZoneDashboardView(ctx, tx, ce)   // läuft transaktional
	},
)
```

**`Watch` — der schnelle Pfad.** Flüchtige Live-Benachrichtigung an
verbundene Clients (SSE/WebSocket). Tenant und Heimatregion filtert `Watch` vor
dem Puffer; liest ein Empfänger zu langsam, verliert er Events.

## Rebuild

`orm.RebuildProjection[DNSZone](ctx, db)` baut das Read-Model neu auf, etwa nach
einer Änderung an `Apply`. Ein Aggregat, das sich nicht falten lässt, hält die
übrigen nicht auf; der Aufruf liefert die Fehler gesammelt.

## Upcaster (Event-Schema-Versionen)

Events sind unveränderlich. Ändert sich ein Format, wird eine neue Version
registriert und ein Upcaster transformiert alte Events **beim Lesen**:

```go
orm.Upcast(db, "zone.record_added", 1,
	func(old RecordAddedV1) (RecordAdded, error) {
		return RecordAdded{Record: old.Entry}, nil
	},
)
```

Ein Upcaster hängt nur am Ereignisnamen. Dieselbe Version zweimal registriert
lehnt `Migrate` ab: Namen mit Upcastern müssen über alle Models eindeutig sein.
`Import` nimmt ältere Versionen an, wenn ihre Kette vollständig ist.

## Snapshots

Snapshots entstehen automatisch nach der Model-Politik (`SnapshotEvery`),
asynchron, nie im Schreibpfad. `Load` faltet Snapshot + Restevents transparent.
Fehlt dabei ein Event auch im Archiv, liefert `Load` einen Fehler statt eines
gekürzten Stands.

Felder des Models mit `json:"-"` bleiben in Snapshot und Export erhalten; mit
eigenem `SnapshotMarshal` ist die App dafür zuständig. Ginge im
Standard-Snapshot Zustand verloren (nicht exportierte Felder, `json:"-"` in
verschachtelten Typen oder Interface-Felder wie `any`), legt ORM++ für dieses
Model keine Snapshots an, archiviert nichts und warnt einmal mit den Feldnamen.
Es lädt dann aus Log und Archiv. `SnapshotMarshal` und `SnapshotUnmarshal` heben
das auf.

Der Standard-Snapshot trägt eine Kennung der Model-Form. Ändert sich die Form
(Feld dazu, weg, umbenannt, anderer Typ), lädt ORM++ das Aggregat aus Log und
Archiv, bis ein neuer Snapshot entsteht. Snapshots bis v1.6.0 tragen keine
Kennung; sie gelten, solange das Model alle ihre Felder kennt. Nach einer
Änderung an `Apply` bleibt [`RebuildProjection`](#rebuild) der Weg.

Ein Worker-Lauf nimmt höchstens 200 Aggregate und setzt beim nächsten fort. Jedes
Aggregat hat für Projektion, Snapshot und Archiv 10 s. Reicht das nicht oder
scheitert es, wird es übersprungen, im Log gemeldet und in wachsenden Abständen
bis zu einer Stunde erneut versucht. Die übrigen laufen weiter.
