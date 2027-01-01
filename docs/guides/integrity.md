---
title: Zeilen gegen Veränderung schützen
description: orm.Verified — ein Prüfwert je Zeile, der direkte Eingriffe in die Datenbank auffallen lässt.
sidebar:
  order: 7
---

Wer Schreibzugriff auf die Datenbank hat, kann an der Anwendung vorbei Zeilen
ändern oder einfügen. Mit `orm.Verified()` fällt das auf: ORM++ legt zu jeder
Zeile einen Prüfwert ab (HMAC-SHA-256, Spalte `row_mac`), den nur berechnen
kann, wer den Schlüssel hat. Passt er nicht, scheitert das Lesen mit
`orm.ErrIntegrity`.

```go
db, err := orm.Open(orm.Postgres(dsn),
	orm.Encryption(keys),
)
orm.Register[User](db, orm.CRUD(), orm.Verified())
```

Der Prüfwert umfasst Tabelle, Tenant, Primärschlüssel und alle Felder. Jeder
Schreibweg von ORM++ pflegt ihn mit. An den Aufrufen der Anwendung ändert sich
nichts.

## Der Schlüssel

Ohne weitere Angabe leitet ORM++ den Schlüssel aus dem von `orm.Encryption` ab.
Ein eigener geht mit `orm.Integrity(keys)`, ebenfalls ein `orm.KeyProvider` mit
mindestens 32 Bytes je Schlüssel. Er gehört nicht in die Datenbank und nicht in
deren Sicherung: Wer beides hat, kann gültige Prüfwerte erzeugen.

Jeder Prüfwert trägt die ID seines Schlüssels. Nach einem Schlüsselwechsel
bleiben alte Zeilen gültig, solange `Key(id)` den alten Schlüssel noch liefert.

Von abgeleitet auf eigen (oder zurück) lässt sich nicht einfach umstellen: Alle
vorhandenen Prüfwerte würden ungültig. Dafür zuerst mit `VerifyIntegrity`
prüfen, dann noch einmal `orm.SealOnly()` eintragen, den Schlüssel wechseln,
`SealExisting` aufrufen und `orm.SealOnly()` wieder entfernen.

## Was erkannt wird und was nicht

| Eingriff direkt in der Datenbank | Erkannt |
|---|---|
| Feld geändert, Zeile eingefügt oder kopiert | ja |
| Zeile einem anderen Tenant zugeordnet | ja |
| Wert anders abgelegt (binär statt Text, Zeit anders geschrieben, `'null'` statt `NULL`, `1.0` in einem Ganzzahlfeld) | ja |
| Prüfwert gelöscht oder aus einer anderen Zeile übernommen | ja |
| Zeile in eine andere Region kopiert (nur mit Topologie) | nur bei `Get`, beim Schreiben und mit `VerifyIntegrity` |
| Zeile gelöscht | nein |
| Älterer, echter Stand derselben Zeile zurückgespielt | nein |
| Region geändert (`geo`) | nein |
| Eingriff mit Kenntnis des Schlüssels | nein |

Gleichwertig sind `NULL` und leer bei einem unverschlüsselten `*[]byte`, `null`
bei Map, Slice und Interface sowie `5` und `5.0` in float- und `any`-Feldern.

`Get`, `First`, `All`, `Iter` und der Tenant-Export prüfen jede gelesene Zeile.
`Count` und `Exists` lesen keine Zeilen und prüfen nichts: Rechte nie allein auf
sie stützen. Auch Bedingungen wertet die Datenbank auf ungeprüften Werten aus.
Eine Zeile kann dadurch in einem Ergebnis fehlen, aber nicht verändert darin
stehen.

`Update`, `Upsert` und `UpdateSet` prüfen die vorhandene Zeile, bevor sie sie
ändern. Sonst bekäme eine manipulierte Zeile beim nächsten Speichern einen
gültigen Prüfwert. `Delete` prüft die gelöschte Zeile nicht, damit man sie
loswird.

## Bei einer bestehenden Anwendung einführen

Neue Tabellen sind von Anfang an geschützt. Bei einer Tabelle, die es schon
gibt, haben die alten Zeilen noch keinen Prüfwert:

1. `orm.Verified(orm.SealOnly())` eintragen und die `SchemaVersion` erhöhen.
   ORM++ schreibt jetzt Prüfwerte, verlangt sie beim Lesen aber noch nicht.
2. Alle Instanzen auf diese Version bringen und die Migration mit
   `FinalizeMigration` abschließen.
3. Einmal `db.SealExisting(ctx)` aufrufen. Das versieht alle alten Zeilen mit
   einem Prüfwert.
4. `orm.SealOnly()` entfernen. Ab jetzt gilt der Schutz. Die `SchemaVersion`
   bleibt dabei gleich.

`SealExisting` erklärt den Inhalt der Tabelle für echt, so wie er in diesem
Moment ist. Deshalb ruft ORM++ es nie von selbst auf. Wer Schritt 3 auslässt,
bekommt beim nächsten `Migrate` einen Fehler, bevor sich etwas ändert.

Zeilen, die nicht so abgelegt sind, wie ORM++ schreibt, lassen sich nicht
versiegeln. Alle anderen bekommen ihren Prüfwert, `SealExisting` meldet
`ErrIntegrity` mit der Anzahl und bis zu 20 Zeilen. Diese Zeilen berichtigen und
`SealExisting` noch einmal aufrufen.

## Felder ergänzen und entfernen

Das geht wie sonst auch, vorhandene Zeilen bleiben gültig. `FinalizeMigration`
bringt ihre Prüfwerte auf den neuen Stand und schreibt dafür die betroffenen
Zeilen einmal neu.

## Den ganzen Bestand prüfen

`VerifyIntegrity` geht alle geschützten Tabellen durch, über alle Tenants, und
hört beim ersten Fund nicht auf:

```go
findings, err := db.VerifyIntegrity(ctx)
if err != nil {
	return err
}
for _, f := range findings {
	log.Printf("%s %s (Tenant %s): %v", f.Model, f.ID, f.Tenant, f.Err)
}
```

Der Lauf eignet sich als nächtlicher Auftrag und nach dem Zurückspielen einer
Datenbanksicherung.

## Eine Zeile meldet `ErrIntegrity`

Zuerst klären, woher die Änderung kommt. Danach bleiben zwei Wege: die Zeile
löschen und neu anlegen, oder sie aus einer Sicherung zurückholen. Einzelne
Zeilen nachträglich für gültig zu erklären, ist nicht vorgesehen.

Ist der Schlüssel verloren, sind die Daten nicht verloren: `orm.Verified()`
herausnehmen und die `SchemaVersion` erhöhen, dann lassen sie sich wieder lesen.
Dabei alle Instanzen gemeinsam umstellen, denn ältere lehnen Zeilen ohne
Prüfwert ab.
Verschlüsselte Felder brauchen weiterhin ihren eigenen Schlüssel. Danach wie
oben neu einführen.

## Aufwand

`Insert` und `Get` brauchen keine zusätzliche Abfrage. `Update` und `Upsert`
lesen die Zeile vorher und dauern um diese eine Abfrage länger.
`UpdateSet` liest und prüft alle getroffenen Zeilen und schreibt sie in Stapeln
von höchstens 100, es dauert bei vielen Zeilen ein Mehrfaches.
Sinnvoll ist `Verified` für Tabellen, an denen Rechte
hängen, etwa Benutzer, Anmeldungen und Mitgliedschaften, nicht für Tabellen mit
sehr vielen Schreibzugriffen.

**Grenzen:** `Verified` gilt für CRUD-Modelle. Auf EventSourced-Modellen lehnt
`Register` es ab.
