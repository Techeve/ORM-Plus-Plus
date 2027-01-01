package orm

import (
	"context"
	"encoding/base64"
	"log/slog"
)

// Vermerke belegen, was ein Fortschrittsstand allein nicht belegt: Sie sind mit dem Schlüssel
// verschlüsselt und an ihren Namen gebunden, nur die Anwendung kann sie ausstellen.

const (
	closedMark = "encrypt-closed:" // + Tabelle.Spalte: keine Freigabe für Klartext mehr
	filledMark = "filled-only:"    // + Tabelle.Spalte: ein leerer Wert ist keine fehlende Angabe
	boundMark  = "bound-only:"     // + Tabelle: hier liegt nichts Ungebundenes mehr
	keyedMark  = "lookup-keyed-only"
)

const markState = "mark"

func (d *DB) writeMark(ctx context.Context, q queryer, name string) error {
	blob, err := encryptValue(d.opts.keys, []byte(name), releaseCell(0, name), "last_key")
	if err != nil {
		return err
	}
	return d.writeProgress(ctx, q, 0, name, base64.StdEncoding.EncodeToString(blob), 0, markState)
}

// genuine: der Text ist für diesen Namen mit dem Schlüssel ausgestellt. Ungebundener Ciphertext
// öffnet überall und taugt nicht als Nachweis.
func (d *DB) genuine(version int, name, text string) bool {
	blob, err := base64.StdEncoding.DecodeString(text)
	if err != nil || len(blob) == 0 || blob[0] != cipherBound {
		return false
	}
	plain, err := decryptValue(d.opts.keys, blob, releaseCell(version, name), "last_key")
	return err == nil && string(plain) == name
}

// hasMark: ein beglaubigter Vermerk mit diesem Namen liegt vor.
func (d *DB) hasMark(ctx context.Context, name string) (bool, error) {
	p, err := d.readProgress(ctx, 0, name)
	if err != nil || p.state != markState {
		return false, err
	}
	if !d.genuine(0, name, p.lastKey) {
		slog.Warn("orm: Vermerk nicht zu prüfen, er zählt nicht", "vermerk", name)
		return false, nil
	}
	return true, d.renewMark(ctx, name, p.lastKey)
}

// renewMark stellt den Vermerk nach einem Schlüsselwechsel neu aus, damit der alte Schlüssel
// eines Tages entfallen kann.
func (d *DB) renewMark(ctx context.Context, name, text string) error {
	blob, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return err
	}
	id, _, err := d.opts.keys.CurrentKey()
	if err != nil || string(blob[2:2+int(blob[1])]) == id {
		return err
	}
	return d.writeMark(ctx, d.q(), name)
}

func (d *DB) dropMark(ctx context.Context, name string) error {
	_, err := d.q().ExecContext(ctx,
		`DELETE FROM ormpp_migration_progress WHERE version = 0 AND step = ?`, name)
	return err
}
