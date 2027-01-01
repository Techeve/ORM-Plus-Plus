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

## Paket 3: Code-Tests mit festen Vorlagen (in Arbeit)

Golden-Tests: Der Test erzeugt das SQL und vergleicht es mit einer Datei unter `testdata/`. Kein Server, Millisekunden je Fall. `go test -run Golden -update` schreibt die Dateien neu, im Diff sieht man jede Änderung.

- Für SQLite, PostgreSQL und YugabyteDB: Tabellen, Partitionen, Indizes, Lockern, Umbau, Trigger, Abfragen, Upsert, Append, Nachlauf.
- Alle Weichen für YugabyteDB sind damit ohne YugabyteDB abgedeckt. **Ändert sich eine YugabyteDB-Vorlage, ist das das Zeichen, den YugabyteDB-Test anzustoßen.**
- Dazu Vorlagen für Formate, die lange lesbar bleiben müssen: Export, Snapshot, Prüfwert, Ciphertext-Aufbau, Prüfsumme der Modelle.

## Paket 4: Sonderfälle (in Arbeit)

- **Gemeinsame Liste ungewöhnlicher Werte** für jeden Feldtyp: leer, NULL, Grenzwerte, NaN, sehr lange Texte, Umlaute, Emoji, NUL-Byte, kaputtes UTF-8, Anführungszeichen in Namen, Jahr 0 und 9999, Zeitzonen, tiefes JSON. Jeder Weg (Schreiben, Lesen, Abfragen, Export, Verschlüsseln) läuft über dieselbe Liste.
- **Fuzz-Tests** von Go für alles, was Text zerlegt: Import, JSON-Zahlen, SQLite-Schema beim Lockern, Ereignistypen, Muster von `OnEvent`, Namenskürzung. Im Standardlauf nur die gespeicherten Fälle, das lange Suchen von Hand.
- **Nachgestellte Datenbankfehler:** Ein Ersatztreiber liefert auf Ansage Schreibkonflikt, verzögerte Schemaänderung, Verbindungsabbruch oder Zeitüberschreitung, und zwar bei jeder einzelnen Anweisung eines Ablaufs. So prüfen wir das Verhalten bei YugabyteDB-Fehlern ohne YugabyteDB.

## Paket 5: Praxistests verkleinern (offen)

- **Langsame Tests kürzen:** Mengen und Fristen über vorhandene Stellgrößen senken (Stapelgröße, Byte-Grenzen, Fristen). Kein Test über 2 Sekunden auf SQLite. Zuerst die 22 langsamsten.
- **PostgreSQL gezielt:** Dort laufen im Standard nur Tests, bei denen PostgreSQL sich anders verhält: Schemaänderungen, Sperren, Partitionen, Nebenläufigkeit, Katalog, Fehlermeldungen. Die Auswahl steht im Test selbst. Schätzung: 250 von 740.
- **Alles auf PostgreSQL** läuft einmal je Release, im Merge Request nach `main`.
- Ersetzt ein Golden-Test einen Praxistest vollständig, fällt der Praxistest weg. Vorher belegen: Den Fehler einbauen, der Ersatz muss ihn finden.

## Paket 6: YugabyteDB als eigener Test (in Arbeit)

Ein Skript startet eigene Container, verteilt die Tests, sammelt die Ergebnisse und räumt auf.

- **Kernauswahl:** Schemaänderungen, Umbau, Append, Import, Index-Abgleich und Regionen, rund 100 Tests.
- **Voll:** alle Tests, mit vier Containern auf dem ai-server zuletzt knapp 50 Minuten.
- **Wann:** voll vor jeder größeren Version und vor einem Einsatz auf YugabyteDB; Kernauswahl, wenn sich eine YugabyteDB-Vorlage ändert oder eine neue YugabyteDB-Version kommt.
- **Ort:** ai-server in Docker, nicht auf den Runnern. Vor großen Versionen zusätzlich die Kernauswahl auf dem Verbund aus fünf Knoten im Labor.
- Danach entfällt der Job in der CI ganz.

## Reihenfolge

Paket 2, dann 3 und 4, dann 5, zuletzt 6. Paket 2 wirkt sofort und ändert keinen Test. Paket 5 kommt nach 3 und 4, damit nichts wegfällt, bevor der Ersatz steht.

## Risiko

Fehler, die nur auf YugabyteDB auftreten, fallen später auf. Zuletzt waren das zwei: ein Export direkt nach einer Schemaänderung und Anweisungen, die auf eine gesperrte Zeile warten. Dagegen stehen die Vorlagen aus Paket 3, die nachgestellten Fehler aus Paket 4 und der feste Termin aus Paket 6.
