package orm

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Der Indexschlüssel der Suchfelder: 32 zufällige Bytes in ormpp_lookup_key,
// verpackt mit dem Hauptschlüssel. Er ändert sich nie; ein Wechsel des
// Hauptschlüssels verpackt ihn nur neu.

const (
	lookupKeyTable  = "ormpp_lookup_key"
	lookupKeyColumn = "wrapped"
	lookupKeySize   = 32
	// lookupSampleBatch Werte liest die Suche nach einem, den der Hauptschlüssel öffnet.
	lookupSampleBatch = 100
)

var lookupKeyCell = cellRef{table: lookupKeyTable, pk: "1"}

// lookupState ist, was eine Instanz über den Suchindex weiß.
type lookupState struct {
	key      atomic.Pointer[[]byte]
	envelope atomic.Pointer[keyEnvelope]
	legacy   sync.Map // Hauptschlüssel → Index-Schlüssel des alten Formats
	settled  sync.Map // *model, dessen Bestand nur noch das neue Format hat
}

// keyEnvelope ist der gespeicherte Umschlag und die Key-ID, die er trägt.
type keyEnvelope struct {
	wrapped []byte
	keyID   string
}

func (d *DB) lookupModels() []*model {
	return slices.DeleteFunc(slices.Clone(d.reg.ordered), func(m *model) bool { return len(m.lookups) == 0 })
}

// loadLookupKey holt den Indexschlüssel oder legt ihn beim ersten Mal an.
func (d *DB) loadLookupKey(ctx context.Context) error {
	if len(d.lookupModels()) == 0 {
		return nil
	}
	wrapped, err := d.readLookupKey(ctx)
	if err == nil && wrapped == nil {
		wrapped, err = d.createLookupKey(ctx)
	}
	if err != nil {
		return err
	}
	key, keyID, err := d.openLookupKey(wrapped)
	if err != nil {
		return fmt.Errorf("orm: Indexschlüssel in %s lässt sich nicht öffnen: %w — den Hauptschlüssel bereitstellen, "+
			"mit dem er verpackt ist, oder die Tabelle aus einer Sicherung wiederherstellen", lookupKeyTable, err)
	}
	d.lookup.key.Store(&key)
	d.lookup.envelope.Store(&keyEnvelope{wrapped: wrapped, keyID: keyID})
	if _, err := d.legacyKey(); err != nil {
		return err
	}
	return d.rewrapLookupKey(ctx)
}

// readLookupKey liefert den Umschlag, nil ohne Zeile.
func (d *DB) readLookupKey(ctx context.Context) (wrapped []byte, err error) {
	err = retryConflicts(ctx, func() error {
		return d.q().QueryRowContext(ctx, `SELECT "wrapped" FROM ormpp_lookup_key WHERE id = 1`).Scan(&wrapped)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return wrapped, err
}

// openLookupKey nimmt nur gebundene Umschläge an: ein ungebundener Wert ließe
// sich von einer anderen Stelle hierher kopieren.
func (d *DB) openLookupKey(wrapped []byte) (key []byte, keyID string, err error) {
	if !looksEncrypted(wrapped) || wrapped[0] != cipherBound {
		return nil, "", errors.New("der Umschlag ist beschädigt")
	}
	key, err = decryptValue(d.opts.keys, wrapped, lookupKeyCell, lookupKeyColumn)
	if err == nil && len(key) != lookupKeySize {
		err = fmt.Errorf("der Umschlag enthält %d statt %d Bytes", len(key), lookupKeySize)
	}
	return key, string(wrapped[2 : 2+int(wrapped[1])]), err
}

// createLookupKey legt den Indexschlüssel an; starten zwei Instanzen zugleich,
// gilt für beide der zuerst gespeicherte.
func (d *DB) createLookupKey(ctx context.Context) ([]byte, error) {
	if err := d.checkNothingKeyed(ctx); err != nil {
		return nil, err
	}
	if err := d.checkMasterKeyFits(ctx); err != nil {
		return nil, err
	}
	key := make([]byte, lookupKeySize)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	wrapped, err := encryptValue(d.opts.keys, key, lookupKeyCell, lookupKeyColumn)
	if err != nil {
		return nil, err
	}
	if err := retryConflicts(ctx, func() error {
		_, err := d.q().ExecContext(ctx, `INSERT INTO ormpp_lookup_key (id, wrapped, created_at) VALUES (1, ?, ?)
			ON CONFLICT (id) DO NOTHING`, wrapped, nowUTC().Format(timeFormat))
		return err
	}); err != nil {
		return nil, fmt.Errorf("orm: Indexschlüssel speichern: %w", err)
	}
	return d.readLookupKey(ctx)
}

// lookupColumns liefert die Suchfelder von m, deren Index-Spalte schon besteht.
func (d *DB) lookupColumns(m *model) ([]*field, error) {
	cols, err := d.dial.tableColumns(d.q(), m.table)
	return slices.DeleteFunc(slices.Clone(m.lookups), func(f *field) bool {
		return !slices.Contains(cols, f.lookupColumn())
	}), err
}

// checkNothingKeyed: Fehlt der Schlüssel, obwohl schon Suchwerte dazu da sind,
// fände ein neuer sie nie.
func (d *DB) checkNothingKeyed(ctx context.Context) error {
	for _, m := range d.lookupModels() {
		fields, err := d.lookupColumns(m)
		if err != nil {
			return err
		}
		for _, f := range fields {
			var found bool
			query := fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM %q WHERE length(%q) = ?)", m.table, f.lookupColumn())
			if err := d.q().QueryRowContext(ctx, query, keyedIndexSize).Scan(&found); err != nil {
				return err
			}
			if !found {
				continue
			}
			// Eine andere Instanz kann Schlüssel und Werte gerade angelegt haben.
			if wrapped, err := d.readLookupKey(ctx); err != nil || wrapped != nil {
				return err
			}
			return fmt.Errorf("orm: Indexschlüssel fehlt in %s, %s.%s hat aber schon Suchwerte dazu — "+
				"die Tabelle aus einer Sicherung wiederherstellen", lookupKeyTable, m.name, f.name)
		}
	}
	return nil
}

// checkMasterKeyFits: Mit einem falschen Hauptschlüssel verpackt, ließe sich
// der Indexschlüssel mit dem richtigen nie mehr öffnen.
func (d *DB) checkMasterKeyFits(ctx context.Context) error {
	for _, m := range d.lookupModels() {
		fields, err := d.lookupColumns(m)
		if err != nil {
			return err
		}
		for _, f := range fields {
			fits, err := d.opensAny(ctx, m, f)
			if err != nil {
				return err
			}
			if !fits {
				return fmt.Errorf("orm: Indexschlüssel nicht angelegt: die vorhandenen Werte von %s.%s lassen sich "+
					"mit diesem Hauptschlüssel nicht lesen — den richtigen Schlüssel bereitstellen", m.name, f.name)
			}
		}
	}
	return nil
}

// opensAny meldet, ob sich mindestens ein Wert mit Suchindex öffnen lässt oder
// es keinen gibt. Meist entscheidet schon die erste Zeile.
func (d *DB) opensAny(ctx context.Context, m *model, f *field) (bool, error) {
	cols := append(m.keyColumns(), f.column)
	found := false
	for after := (*rowKey)(nil); ; {
		where, args := m.pageWhere(fmt.Sprintf("%q IS NOT NULL", f.lookupColumn()), nil, after)
		query := fmt.Sprintf("SELECT %s FROM %q", quoteAll(cols...), m.table) + where + m.pageTail(lookupSampleBatch)
		rows, err := queryRaw(ctx, d.q(), query, args, len(cols))
		if err != nil || len(rows) == 0 {
			return !found, err
		}
		for _, raws := range rows {
			key, values := m.splitKey(raws)
			after = &key
			cell, cellErr := m.cellAt(key)
			blob, _ := rawBytes(values[0])
			if cellErr != nil || !looksEncrypted(blob) {
				continue
			}
			found = true
			if _, err := decryptValue(d.opts.keys, blob, cell, f.column); err == nil {
				return true, nil
			}
		}
	}
}

// startRewrap verpackt nach einem Wechsel im Betrieb ohne Neustart neu. Eigene
// Schleife: ein hängender Schlüsselgeber darf den Herzschlag nicht anhalten.
func (d *DB) startRewrap(ctx context.Context) {
	if d.lookup.envelope.Load() == nil {
		return
	}
	d.beatWG.Add(1)
	go func() {
		defer d.beatWG.Done()
		tick := time.NewTicker(d.beatEvery)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = d.rewrapLookupKey(bctx) // der nächste Takt versucht es wieder
				cancel()
			}
		}
	}()
}

// rewrapLookupKey verpackt mit dem aktuellen Hauptschlüssel neu; danach braucht
// der Index den alten nicht mehr. Ohne Wechsel kostet das keine Abfrage.
func (d *DB) rewrapLookupKey(ctx context.Context) error {
	old := d.lookup.envelope.Load()
	if old == nil {
		return nil
	}
	keyID, _, err := d.opts.keys.CurrentKey()
	if err != nil || keyID == old.keyID {
		return err
	}
	wrapped, err := encryptValue(d.opts.keys, *d.lookup.key.Load(), lookupKeyCell, lookupKeyColumn)
	if err != nil {
		return err
	}
	res, err := d.q().ExecContext(ctx, `UPDATE ormpp_lookup_key SET wrapped = ? WHERE id = 1 AND wrapped = ?`,
		wrapped, old.wrapped)
	if err != nil {
		return fmt.Errorf("orm: Indexschlüssel neu verpacken: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return d.adoptEnvelope(ctx)
	}
	d.lookup.envelope.Store(&keyEnvelope{wrapped: wrapped, keyID: keyID})
	return nil
}

// adoptEnvelope übernimmt den Umschlag, den eine andere Instanz inzwischen
// gespeichert hat: Nur diesen könnte der nächste Wechsel ersetzen.
func (d *DB) adoptEnvelope(ctx context.Context) error {
	wrapped, err := d.readLookupKey(ctx)
	if err != nil {
		return err
	}
	_, keyID, err := d.openLookupKey(wrapped)
	if err != nil {
		return fmt.Errorf("orm: Indexschlüssel in %s: %w", lookupKeyTable, err)
	}
	d.lookup.envelope.Store(&keyEnvelope{wrapped: wrapped, keyID: keyID})
	return nil
}

// --- Format dieser Instanz ---

// joinRegister lädt den Indexschlüssel und trägt die Instanz mit dem Format
// ein, das sie neben den lebenden schreiben darf.
func (d *DB) joinRegister(ctx context.Context) error {
	if err := d.loadLookupKey(ctx); err != nil {
		return err
	}
	keyed, err := d.keyedOnly(ctx)
	if err != nil {
		return err
	}
	old, err := d.livesWithoutLookupKey(ctx)
	if err != nil {
		return err
	}
	if err := d.registerAs(ctx, old && !keyed); err != nil {
		return err
	}
	// Noch einmal nach dem Eintragen: Eine ältere Instanz kann dazwischen gestartet sein.
	if !old {
		if old, err = d.livesWithoutLookupKey(ctx); err != nil || !old {
			return err
		}
		if err := d.registerAs(ctx, !keyed); err != nil {
			return err
		}
	}
	if keyed {
		d.warnOldIndexWriter()
	}
	// Ab hier schreibt eine Instanz das alte Format: nichts gilt mehr als fertig.
	return d.reopenLookupTables(ctx)
}

// keyedOnly: die Suchwerte waren schon ganz umgestellt, das alte Format kommt nicht zurück.
func (d *DB) keyedOnly(ctx context.Context) (bool, error) {
	if len(d.lookupModels()) == 0 {
		return false, nil
	}
	return d.hasMark(ctx, keyedMark)
}

func (d *DB) warnOldIndexWriter() {
	d.oldWriterSeen.Store(true)
	slog.Warn("orm: eine ältere Instanz läuft neben umgestellten Suchwerten — sie findet neue Werte nicht; " +
		"diese Instanz bleibt beim neuen Format und sucht in beiden")
}

func (d *DB) registerAs(ctx context.Context, besideOld bool) error {
	format := currentFormat
	if besideOld {
		format = formatReadsLookupKey
	}
	d.switchFormat(int32(format))
	return d.registerInstance(ctx)
}

// livesWithoutLookupKey meldet eine lebende Instanz, die das neue Format nicht
// findet. Ohne Suchfelder ist sie ohne Belang.
func (d *DB) livesWithoutLookupKey(ctx context.Context) (bool, error) {
	if len(d.lookupModels()) == 0 {
		return false, nil
	}
	id, _, err := d.livingInstance(ctx, "format", formatReadsLookupKey)
	return id != "", err
}

// followFormat richtet sich im Betrieb nach dem Register: Ist die letzte ältere
// Instanz weg, schreibt diese das neue Format. Startet wieder eine, sucht sie in beiden und schreibt
// das alte nur, solange die Suchwerte nie ganz umgestellt waren.
func (d *DB) followFormat(ctx context.Context) error {
	if len(d.lookupModels()) == 0 {
		return nil
	}
	old, err := d.livesWithoutLookupKey(ctx)
	if err != nil {
		return err
	}
	writes := d.format.Load() >= formatWritesLookupKey
	if !old {
		d.oldWriterSeen.Store(false)
		if !writes {
			d.switchFormat(formatWritesLookupKey)
		}
		return nil
	}
	if !writes {
		return nil
	}
	keyed, err := d.keyedOnly(ctx)
	switch {
	case err != nil:
		return err
	case !keyed:
		d.switchFormat(formatReadsLookupKey)
	case d.oldWriterSeen.Load():
		return nil
	default:
		d.warnOldIndexWriter()
	}
	return d.reopenLookupTables(ctx)
}

func (d *DB) switchFormat(format int32) {
	if was := d.format.Swap(format); was != 0 && was != format {
		slog.Info("orm: Format dieser Instanz gewechselt", "von", was, "auf", format)
	}
}
