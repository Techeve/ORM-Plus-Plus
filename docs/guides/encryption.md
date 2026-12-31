---
title: Feld-Verschlüsselung
description: encrypted-Tag, Schlüsselrotation, Grenzen.
sidebar:
  order: 6
---

Felder mit dem Tag `encrypted` werden von der Engine vor dem Schreiben
verschlüsselt (**AES-256-GCM**) und beim Lesen transparent entschlüsselt — auf
allen Backends identisch, die DB sieht nur Ciphertext (`BYTEA`/`BLOB`).

```go
type ProviderAccount struct {
	ID     orm.ID `orm:"pk"`
	Name   string `orm:"index"`
	APIKey string `orm:"encrypted,required"`
}

db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(orm.StaticKey(keyFromKMS)),   // Pflicht, sobald ein Model `encrypted` nutzt
)
```

**Regeln:**

- `orm.Encryption(provider)` ist eine `Open`-Option; ohne sie schlägt `Migrate`
  bei Modellen mit `encrypted`-Feldern fehl. `orm.StaticKey([]byte)` (32 Bytes)
  ist der einfachste Provider; das `orm.KeyProvider`-Interface (aktueller
  Schlüssel + Lookup per Key-ID) ist von Tag 1 **rotationsfähig** — jeder
  Ciphertext trägt die ID des benutzten Schlüssels, Rotation erfolgt lazy beim
  nächsten Schreiben.
- `encrypted` gilt für `string`- und `[]byte`-Felder (auch Pointer) und ist
  nicht kombinierbar mit `pk`/`index`/`json`/`version`/`default`/`enum`/`ref`.
  `unique` geht nur zusammen mit `lookup` (Blind-Index für Gleichheits-Suchen).
- Verschlüsselte Felder sind **nicht indizierbar, nicht filterbar und nicht
  sortierbar** — die DB kann Ciphertext nicht sinnvoll vergleichen.
- **v1-Umfang:** `encrypted` wirkt auf CRUD-Modellen. Auf EventSourced-Modellen
  (Snapshots und Event-Payloads, auch in verschachtelten Typen; ebenso `lookup`)
  wird es aktuell bei `Migrate` abgelehnt und folgt in einer späteren Version.
  Abgelehnt wird es auch in einem `orm:"json"`-Feld, denn das steht im Klartext
  in der Datenbank. Ein Geheimnis deshalb als eigenes Feld ins Model schreiben
  oder mit `json:"-"` ausschließen.

## Werte an ihre Zeile gebunden

Jeder Ciphertext gilt nur für die Tabelle, die Spalte, den Tenant und die Zeile,
für die er geschrieben wurde. Kopiert ihn jemand mit Schreibzugriff auf die
Datenbank woandershin, schlägt das Lesen fehl. Einen älteren Wert derselben
Zelle zurückzuspielen, fällt dagegen nicht auf.

Der Suchindex eines `lookup`-Felds gilt je Tabelle, Spalte und Tenant, aber nicht
je Zeile. Dafür vergleichen
`First`, `All` und `Iter` jeden Treffer mit dem gesuchten Wert und melden einen
Fehler, wenn er nicht passt. `UpdateSet` und `Delete` tun das ebenso: Sie lesen
die Treffer vorher gesperrt, in derselben Transaktion. `Count` und `Exists` tun
das nicht: Rechte nie allein auf sie stützen.

Werte aus älteren ORM++-Versionen haben diese Bindung noch nicht. So stellt man
eine bestehende Anwendung um:

1. Alle Instanzen auf eine Version bringen, die gebundene Werte **liest**.
2. Alle Instanzen auf eine Version bringen, die sie **schreibt**. `Migrate`
   bindet dann auch den Bestand. Zurück geht es danach nur noch bis Schritt 1.

Danach nimmt ORM++ ungebundene Werte von selbst nicht mehr an
(`ErrUnboundCiphertext`): frühestens einen Tag nach der Umstellung, wenn keine
ältere Instanz mehr läuft und kein ungebundener Wert mehr da ist. Solange welche
bleiben, warnt `Migrate`, und sie bleiben lesbar. Schreibt wieder eine ältere
Instanz, gilt die Ablehnung so lange nicht. Steht derselbe alte Ciphertext in
mehreren Spalten oder bei mehreren Tenants, bleibt er ungebunden; den Wert dann
über die Anwendung neu setzen. Wer in die Datenbank schreiben kann, kann diese
selbsttätige Ablehnung aufheben; die feste Einstellung ist `orm.RequireBound()`.

`orm.RequireBound()` schaltet die Ablehnung fest ein, frühestens einen Tag nach
Schritt 2:

```go
db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(keys, orm.RequireBound()),
)
```

Ist dann noch etwas übrig, meldet `Migrate` `ErrUnboundCiphertext`. Auch
`orm.EncryptFields` verschlüsselt damit keinen Klartext mehr; für einen solchen
Schritt muss `RequireBound` einmal weg.

Kommt eine `encrypted`-Pflichtspalte nachträglich dazu, sind ihre Zellen zuerst
leer. `Migrate` füllt sie mit einem verschlüsselten Leerwert. Mit `RequireBound`
lehnt ORM++ leere Zellen danach ab: ab dem ersten Start, der mindestens einen Tag
später liegt, wenn `FinalizeMigration` gelaufen ist und keine Instanz mit älterem
Schema mehr läuft. `NULL` in Pointer-Feldern bleibt erlaubt.

Läuft nur eine Instanz, darf Schritt 1 entfallen: alte Version beenden, neue
starten.

## Bestehenden Klartext verschlüsseln

`orm.EncryptFields` verschlüsselt vorhandene Spalten als Schritt einer
[Migration](/guides/migration/). Als Text gespeicherte Werte (SQLite) sind dabei
immer Klartext. Sieht ein Wert wie Ciphertext aus und lässt sich nicht öffnen,
gilt er in `string`-Feldern als Klartext, wenn er gültiges UTF-8 ist. In
`[]byte`-Feldern, ohne gültiges UTF-8 oder mit `RequireBound` bricht der Schritt
ab und nennt Tabelle, Schlüssel und Feld.

Klartext nimmt der Schritt nur an, solange die Umstellung der Spalte läuft. Ist
sie abgeschlossen, bricht ein erneuter Lauf an Klartext ab; den Wert dann über die
Anwendung neu setzen. Einen unterbrochenen Schritt vor einem Update von ORM++ mit
der bisherigen Version zu Ende bringen.

Laufen noch Instanzen mit älterer `SchemaVersion`, bleibt die Umstellung offen.
Ein späterer Start ohne sie verschlüsselt den Klartext, den sie nachgeschrieben
haben. `FinalizeMigration` scheitert an einer Zeile, die sich nicht umstellen
lässt.

ORM++ entfernt dabei seine Indizes auf der Spalte. Ein eindeutiger bleibt, bis
keine ältere Instanz mehr läuft: Solange weist er doppelte Klartextwerte ab. Auf SQLite läuft danach
`VACUUM`, damit früherer Klartext nicht in der Datei stehen bleibt. Liest gerade
jemand die Datenbank, steht eine Warnung im Log; dann `VACUUM` einmal von Hand
ausführen. Sicherungen von vorher enthalten den Klartext weiterhin.

## Suchindex

Der Index eines `lookup`-Felds entsteht mit einem eigenen Schlüssel. Er liegt in
der Tabelle `ormpp_lookup_key`, verpackt mit dem Hauptschlüssel.

- **Schlüsselwechsel:** Suche und `unique` wirken weiter, neu aufgebaut wird
  nichts. ORM++ verpackt nur den Indexschlüssel neu, beim Start oder wenige
  Sekunden nach einem Wechsel im Betrieb. So lange muss der alte Hauptschlüssel
  noch verfügbar sein.
- **Sicherung:** `ormpp_lookup_key` gehört dazu. Fehlt die Zeile, startet die
  Anwendung nicht.
- **Update von einer älteren Version:** `Migrate` stellt vorhandene Werte um,
  sobald keine Instanz der alten Version mehr läuft. Bei einem rollenden Update
  ist das der nächste Start danach. **Zurück auf die ältere Version geht es dann
  nicht mehr**, sie fände die neuen Werte nicht. Bis alles umgestellt ist, den
  Hauptschlüssel nicht wechseln.
- **Fehlende Suchwerte** trägt `Migrate` nach, etwa für ein neues `lookup`-Tag
  auf einer bestehenden Spalte oder für Zeilen älterer Instanzen.
- **Doppelte Werte:** Kommt eine `unique`-Regel über ein `lookup`-Feld neu auf
  den Bestand, und wären zwei Werte ohne Groß- und Kleinschreibung und
  Randleerraum gleich, bricht `Migrate` vor jeder Änderung ab und nennt Tabelle
  und Schlüssel.
- **Grenze:** Der Indexschlüssel bleibt bei einem Wechsel derselbe. Wer den alten
  Hauptschlüssel und eine alte Kopie der Datenbank hat, könnte auch neue
  Suchwerte durch Ausprobieren zuordnen. Neue verschlüsselte Werte öffnet er
  damit nicht.

## Beispiel: Schlüsselrotation

`StaticKey` reicht für den Einstieg, ist aber ein einzelner Schlüssel ohne
Rotation. Für den Produktivbetrieb implementiert man `orm.KeyProvider` selbst
— zum Beispiel gegen ein KMS, das mehrere Schlüsselversionen kennt:

```go
type kmsKeys struct{ kms *kms.Client }

// CurrentKey liefert den Schlüssel, mit dem NEU geschrieben wird.
func (k kmsKeys) CurrentKey() (id string, key []byte, err error) {
	return k.kms.CurrentKeyID(), k.kms.Fetch(k.kms.CurrentKeyID()), nil
}

// Key löst eine im Ciphertext gespeicherte Key-ID beim LESEN auf.
func (k kmsKeys) Key(id string) ([]byte, error) {
	return k.kms.Fetch(id), nil
}

db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(kmsKeys{kms: kmsClient}),
)
```

Rotation braucht keinen Migrationsschritt: sobald das KMS eine neue
`CurrentKeyID()` liefert, verschlüsseln alle folgenden Schreibvorgänge damit.
Alte Zeilen bleiben lesbar, weil ihr Ciphertext die ursprüngliche Key-ID trägt
und `Key(id)` sie auflöst. Suchfelder finden sie weiterhin
([Suchindex](#suchindex)). Alt- und Neuschlüssel koexistieren, bis ein
Batch-Migrationsprozess (siehe [Migration](/guides/migration/)) die
Bestandszeilen bei Gelegenheit neu verschlüsselt.
