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

## Werte an ihre Zeile gebunden

Jeder Ciphertext gilt nur für die Tabelle, die Spalte, den Tenant und die Zeile,
für die er geschrieben wurde. Kopiert ihn jemand mit Schreibzugriff auf die
Datenbank woandershin, schlägt das Lesen fehl. Einen älteren Wert derselben
Zelle zurückzuspielen, fällt dagegen nicht auf.

Der Suchindex eines `lookup`-Felds ist nicht gebunden. Dafür vergleichen
`First`, `All` und `Iter` jeden Treffer mit dem gesuchten Wert und melden einen
Fehler, wenn er nicht passt. `UpdateSet` und `Delete` tun das ebenso: Sie lesen
die Treffer vorher gesperrt, in derselben Transaktion. `Count` und `Exists` tun
das nicht: Rechte nie allein auf sie stützen.

Werte aus älteren ORM++-Versionen haben diese Bindung noch nicht. So stellt man
eine bestehende Anwendung um:

1. Alle Instanzen auf eine Version bringen, die gebundene Werte **liest**.
2. Alle Instanzen auf eine Version bringen, die sie **schreibt**. `Migrate`
   bindet dann auch den Bestand. Zurück geht es danach nur noch bis Schritt 1.
3. Frühestens einen Tag später `orm.RequireBound()` einschalten:

```go
db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(keys, orm.RequireBound()),
)
```

Erst Schritt 3 macht den Schutz vollständig, weil die Engine dann keine alten
Werte mehr annimmt. Ist noch etwas übrig, meldet `Migrate`
`ErrUnboundCiphertext`. Auch `orm.EncryptFields` verschlüsselt damit keinen
Klartext mehr; für einen solchen Schritt muss `RequireBound` einmal weg.

Läuft nur eine Instanz, darf Schritt 1 entfallen: alte Version beenden, neue
starten.

## Bestehenden Klartext verschlüsseln

`orm.EncryptFields` verschlüsselt vorhandene Spalten als Schritt einer
[Migration](/guides/migration/). Als Text gespeicherte Werte (SQLite) sind dabei
immer Klartext. Sieht ein Wert wie Ciphertext aus und lässt sich nicht öffnen,
gilt er in `string`-Feldern als Klartext, wenn er gültiges UTF-8 ist. In
`[]byte`-Feldern, ohne gültiges UTF-8 oder mit `RequireBound` bricht der Schritt
ab und nennt Tabelle, Schlüssel und Feld.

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
und `Key(id)` sie auflöst — Alt- und Neuschlüssel koexistieren, bis ein
Batch-Migrationsprozess (siehe [Migration](/guides/migration/)) die
Bestandszeilen bei Gelegenheit neu verschlüsselt.
