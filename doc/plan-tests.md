# Plan: schnellere Tests mit Schwerpunkt Code-Tests

Stand je Paket: offen, in Arbeit, zu prüfen, fertig.

## Ziel

- Eine Pipeline belegt höchstens 5 Minuten Rechenzeit, ein ganzes Release höchstens 15.
- Die meisten Fehler findet ein Code-Test ohne Datenbank in Sekunden.
- Praxistests laufen auf SQLite und PostgreSQL. YugabyteDB ist ein eigener Test, den wir selbst anstoßen.

## Ausgangslage (gemessen am 01.01.2027)

| Teil | Rechenzeit je Pipeline |
|---|---|
| YugabyteDB, 32 Jobs | 208 bis 228 min |
| SQLite, mit Race-Detector | bis 5 min, davon rund 2 min Übersetzen |
| PostgreSQL, mit Race-Detector | bis 3,5 min, davon rund 2 min Übersetzen |
| Lint und Schwachstellenprüfung | 1,5 bis 4 min |

Ein Release durchlief vier Pipelines (develop, Merge Request, main, Tag), zusammen rund 15 Stunden. 740 Tests, davon laufen nur rund 110 bis 130 in unter 10 ms. Die 20 langsamsten Tests brauchen auf SQLite 37 % der Testzeit, meist wegen großer Datenmengen oder fester Wartezeiten.

## Wie verschieden sind PostgreSQL und YugabyteDB?

Im Code wenig: derselbe Treiber, fast dasselbe SQL, rund ein Dutzend Weichen. Im Verhalten mehr: Schemaänderungen laufen nicht in Transaktionen, Knoten kennen sie erst verzögert, Schreibkonflikte kommen als Fehler statt als Warten. Solche Fehler zeigt PostgreSQL nicht. Deshalb bleibt der YugabyteDB-Test, aber nur dort, wo er etwas beiträgt.

## Paket 1: YugabyteDB aus dem Standard nehmen (fertig, 345066b)

Der Job startet nur noch mit `YUGABYTE=true`. Eine Pipeline brauchte danach 5 bis 11 Minuten Rechenzeit und unter 5 Minuten Laufzeit.

## Paket 2: Nichts doppelt laufen lassen (zu prüfen)

- `main` und Tags testen nicht erneut: Ihr Inhalt ist mit dem geprüften Merge Request identisch. Der Tag erzeugt nur Changelog und Release.
- Reine Doku-Änderungen starten keine Go-Tests.
- Ein Job übersetzt einmal und prüft damit SQLite und PostgreSQL, statt zweimal zu übersetzen.
- Der Race-Detector bleibt auf beiden an: Ohne ihn bräuchte PostgreSQL eine zweite Übersetzung, und die dauert länger als die Tests.
- Lint nutzt das fertige Image, statt das Werkzeug bei jedem Lauf selbst zu bauen (rund 1,5 Minuten).
- Ein neuer Push bricht die veraltete Pipeline ab, Release und Doku-Auslieferung ausgenommen.
- PostgreSQL im Test ohne Plattensicherung (`fsync=off`): gemessen 113 statt 134 Sekunden. Daten im Arbeitsspeicher kann ein GitLab-Job nicht anfordern.

Erwartung: rund 20 Minuten je Release statt rund 31. Gemessen wird beim ersten Push.

## Paket 3: Code-Tests mit festen Vorlagen (zu prüfen)

Golden-Tests: Der Test erzeugt das SQL und vergleicht es mit einer Datei unter `testdata/`. Kein Server, Millisekunden je Fall. `go test -run Golden -update` schreibt die Dateien neu, im Diff sieht man jede Änderung.

- Für SQLite, PostgreSQL und YugabyteDB: Tabellen, Partitionen, Indizes, Lockern, Umbau, Trigger, Abfragen, Upsert, Append, Nachlauf.
- Alle Weichen für YugabyteDB sind damit ohne YugabyteDB abgedeckt. **Ändert sich eine YugabyteDB-Vorlage, ist das das Zeichen, den YugabyteDB-Test anzustoßen.**
- 66 SQL-Fälle und 12 Formate, zusammen 0,2 Sekunden. Zwölf absichtlich eingebaute Fehler haben sie alle gefunden.
- Dazu Vorlagen für Formate, die lange lesbar bleiben müssen: Export, Snapshot, Prüfwert, Ciphertext-Aufbau, Prüfsumme der Modelle.

## Paket 4: Sonderfälle (zu prüfen)

- **Gemeinsame Liste ungewöhnlicher Werte** für jeden Feldtyp: leer, NULL, Grenzwerte, NaN, sehr lange Texte, Umlaute, Emoji, NUL-Byte, kaputtes UTF-8, Anführungszeichen in Namen, Jahr 0 und 9999, Zeitzonen, tiefes JSON. Jeder Weg (Schreiben, Lesen, Abfragen, Export, Verschlüsseln) läuft über dieselbe Liste.
- **Fuzz-Tests** von Go für alles, was Text zerlegt: Import, JSON-Zahlen, SQLite-Schema beim Lockern, Ereignistypen, Muster von `OnEvent`, Namenskürzung. Im Standardlauf nur die gespeicherten Fälle, das lange Suchen von Hand.
- **Nachgestellte Datenbankfehler:** Ein Ersatztreiber liefert auf Ansage Schreibkonflikt, verzögerte Schemaänderung, Verbindungsabbruch oder Zeitüberschreitung, und zwar bei jeder einzelnen Anweisung eines Ablaufs. So prüfen wir das Verhalten bei YugabyteDB-Fehlern ohne YugabyteDB.

Die Tests haben acht Fehler in der Bibliothek gefunden, alle sind in diesem Zug behoben. Für Anwendungen ändert sich:

- JSON-Felder und Payloads mit ungültigem UTF-8 oder mit Zeiten in Zonen mit Sekunden enden mit `ErrInvalidValue`, statt still verändert gespeichert zu werden.
- `Eq`, `Ne` und `In` mit leerer Zeit, leerer ID oder `nil`-Bytes treffen in Zeigerfeldern die als `NULL` gespeicherten Zeilen.
- `-0.0` wird überall als `0.0` gespeichert.

## Paket 5: Praxistests verkleinern (zu prüfen)

- **Langsame Tests gekürzt:** 28 Tests arbeiten mit kleineren Stapeln und kürzeren Fristen. Die Grenzen sind dafür je `DB` einstellbar, aber nur innerhalb des Pakets; die Vorgaben sind unverändert. Jeder gekürzte Test findet einen absichtlich eingebauten Fehler weiterhin.
- **PostgreSQL bleibt vollständig.** Geplant war eine Auswahl von rund 250 Tests. Gemessen dauert die ganze Suite dort nur noch 91 Sekunden, eine Auswahl sparte also rund eine Minute und ließe Prüfungen weg.
- **Kein Praxistest entfällt** zugunsten eines Golden-Tests: Bei diesen Laufzeiten lohnt es nicht.

Gemessen am 02.01.2027 mit Race-Detector, 8 Kerne, Linux, mit allen neuen Tests:

| Schritt | Dauer |
|---|---|
| Übersetzen ohne Cache | 118 s |
| SQLite, ganze Suite | 77 s |
| PostgreSQL, ganze Suite | 91 s |

## Paket 6: YugabyteDB als eigener Test (zu prüfen)

`scripts/yugabyte-test.sh` startet eigene Container, verteilt die Tests, sammelt die Ergebnisse und räumt auf.

- **Kernauswahl:** Schemaänderungen, Umbau, Append, Import, Index-Abgleich und Regionen, 107 Tests. Die Liste steht in `kern_test.go`. Gemessen am 02.01.2027 auf dem ai-server mit vier Containern: 15 Minuten, 103 bestanden, 4 übersprungen.
- **Voll:** alle Tests, mit vier Containern auf dem ai-server zuletzt knapp 50 Minuten.
- **Wann:** voll vor jeder größeren Version und vor einem Einsatz auf YugabyteDB; Kernauswahl, wenn sich eine YugabyteDB-Vorlage ändert oder eine neue YugabyteDB-Version kommt.
- **Ort:** ai-server in Docker, nicht auf den Runnern. Vor großen Versionen zusätzlich die Kernauswahl auf dem Verbund aus fünf Knoten im Labor.
- Der Job in der CI ist entfernt.

## Reihenfolge

Paket 2, dann 3 und 4, dann 5, zuletzt 6. Paket 2 wirkt sofort und ändert keinen Test. Paket 5 kommt nach 3 und 4, damit nichts wegfällt, bevor der Ersatz steht.

## Risiko

Fehler, die nur auf YugabyteDB auftreten, fallen später auf. Zuletzt waren das zwei: ein Export direkt nach einer Schemaänderung und Anweisungen, die auf eine gesperrte Zeile warten. Dagegen stehen die Vorlagen aus Paket 3, die nachgestellten Fehler aus Paket 4 und der feste Termin aus Paket 6.
