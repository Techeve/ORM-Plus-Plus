package orm

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Herkunft der Zeilen eines ReplaceModel: Zu jeder übertragenen Alt-Zeile steht fest, welche
// Zeile der neuen Tabelle sie ist und welcher alte Stand dort ankam. Nur so treffen spätere
// Änderungen die eigene Kopie und überschreiben nichts Neueres.

const (
	originKeyInfo = "ormpp-dualwrite-origin-v1"
	// originsStep markiert einen Schritt, der seit seinem Beginn jede Zeile festhält.
	originsStep = "origins:"
)

type oldKey struct{ tenant, id string }

type origin struct {
	newID string
	state string // Fingerabdruck des angewandten alten Standes, leer solange unvollständig
	mac   string // "Key-ID:Prüfsumme", leer ohne Schlüssel
}

// loadOrigins liefert die Einträge zu alten IDs, je Tenant. Alte Einträge der
// Warteschlange nennen keinen Tenant, deshalb wird nur nach der ID gesucht.
func loadOrigins(ctx context.Context, q queryer, table string, oldIDs []string) (map[oldKey]origin, error) {
	out := map[oldKey]origin{}
	for chunk := range slices.Chunk(oldIDs, idChunk) {
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(chunk)), ", ")
		args := []any{table}
		for _, id := range chunk {
			args = append(args, id)
		}
		rows, err := q.QueryContext(ctx, `SELECT tenant_id, old_id, new_id, old_state, mac FROM ormpp_dualwrite_ids
			WHERE tbl = ? AND old_id IN (`+marks+`)`, args...)
		if err != nil {
			return nil, err
		}
		if err := scanOrigins(rows, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func scanOrigins(rows *sql.Rows, out map[oldKey]origin) error {
	defer rows.Close()
	for rows.Next() {
		var k oldKey
		var o origin
		if err := rows.Scan(&k.tenant, &k.id, &o.newID, &o.state, &o.mac); err != nil {
			return err
		}
		out[k] = o
	}
	return rows.Err()
}

// originKey liefert den Schlüssel der Prüfsummen zur Key-ID, bei "" den aktuellen.
// Ohne konfigurierten Schlüssel ist er nil.
func (d *DB) originKey(id string) (string, []byte, error) {
	p, _ := d.integrityProvider()
	if p == nil {
		return "", nil, nil
	}
	var master []byte
	var err error
	if id == "" {
		id, master, err = p.CurrentKey()
	} else {
		master, err = p.Key(id)
	}
	if err != nil {
		return "", nil, fmt.Errorf("%w: %w", errNoMACKey, err)
	}
	return id, deriveKey(master, originKeyInfo), nil
}

// fingerprint: mit Schlüssel, damit sich verschlüsselte Werte nicht durchprobieren lassen.
func fingerprint(key, digest []byte) string {
	if key == nil {
		return hex.EncodeToString(digest)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(digest)
	return hex.EncodeToString(mac.Sum(nil))
}

func originSum(key []byte, table string, old oldKey, o origin) []byte {
	var msg []byte
	for _, part := range []string{table, old.tenant, old.id, o.newID, o.state} {
		msg = appendLP(msg, part)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(msg)
	return mac.Sum(nil)
}

func originError(table string, old oldKey, cause error) error {
	err := fmt.Errorf("%w: Zuordnung %s(%s) in ormpp_dualwrite_ids", ErrIntegrity, table, old.id)
	if cause != nil {
		err = fmt.Errorf("%w: %w", err, cause)
	}
	return badRow(err)
}

// checkOrigin prüft die Prüfsumme eines Eintrags und liefert den Schlüssel dazu. Ohne
// Prüfsumme gilt er nur ohne Schlüssel oder in einer Umstellung eines älteren Standes.
func (d *DB) checkOrigin(table string, old oldKey, o origin, complete bool) ([]byte, error) {
	if o.mac == "" {
		_, current, err := d.originKey("")
		if err != nil || current == nil || !complete && o.state == "" {
			return nil, err
		}
		return nil, originError(table, old, nil)
	}
	idHex, sumHex, _ := strings.Cut(o.mac, ":")
	id, idErr := hex.DecodeString(idHex)
	sum, sumErr := hex.DecodeString(sumHex)
	if err := errors.Join(idErr, sumErr); err != nil {
		return nil, originError(table, old, err)
	}
	_, key, err := d.originKey(string(id))
	if err != nil {
		return nil, originError(table, old, err)
	}
	if key == nil || !hmac.Equal(sum, originSum(key, table, old, o)) {
		return nil, originError(table, old, nil)
	}
	return key, nil
}

// rememberOrigin hält fest, was aus der Alt-Zeile wurde; ohne digest ist der Stand unvollständig.
func (d *DB) rememberOrigin(ctx context.Context, q queryer, table string, old oldKey, newID string, digest []byte) error {
	id, key, err := d.originKey("")
	if err != nil {
		return err
	}
	o := origin{newID: newID}
	if digest != nil {
		o.state = fingerprint(key, digest)
	}
	if key != nil {
		o.mac = hex.EncodeToString([]byte(id)) + ":" + hex.EncodeToString(originSum(key, table, old, o))
	}
	_, err = q.ExecContext(ctx, `INSERT INTO ormpp_dualwrite_ids (tbl, tenant_id, old_id, new_id, old_state, mac)
		VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (tbl, tenant_id, old_id) DO UPDATE SET
		new_id = excluded.new_id, old_state = excluded.old_state, mac = excluded.mac`,
		table, old.tenant, old.id, o.newID, o.state, o.mac)
	return err
}

func forgetID(ctx context.Context, q queryer, table string, old oldKey) error {
	_, err := q.ExecContext(ctx, `DELETE FROM ormpp_dualwrite_ids
		WHERE tbl = ? AND tenant_id = ? AND old_id = ?`, table, old.tenant, old.id)
	return err
}

// --- Stand der Alt-Zeile ---

// oldDigest fasst den Stand einer Alt-Zeile zusammen. Verschlüsselte Felder zählen mit
// ihrem Klartext: Eine neue Nonce allein ist keine Änderung.
func oldDigest(m *model, v reflect.Value, raws []any, tenant, geo string) []byte {
	h := sha256.New()
	put := func(name string, value any) {
		if b, ok := value.([]byte); ok {
			value = string(b)
		}
		h.Write(fmt.Appendf(nil, "%q=%T:%q;", name, value, fmt.Sprint(value)))
	}
	for i, f := range m.fields {
		value := raws[i]
		if f.encrypted {
			value = plainOf(v.FieldByIndex(f.index))
		}
		put(f.column, value)
	}
	put("tenant_id", tenant)
	put("geo", geo)
	return h.Sum(nil)
}

func plainOf(v reflect.Value) any {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	return v.Interface()
}

// --- Vollständigkeit der Einträge ---

// keepsOrigins: Hält der Schritt seit seinem Beginn jede Zeile fest?
func (d *DB) keepsOrigins(ctx context.Context, cr *compiledReplace) (bool, error) {
	p, err := d.readProgress(ctx, cr.version, originsStep+cr.name)
	return p.state == "done", err
}

// markOrigins gilt nur für einen Schritt, den noch kein älterer Stand begonnen hat.
func (d *DB) markOrigins(ctx context.Context, cr *compiledReplace, begun progress) error {
	if begun != (progress{}) {
		return nil
	}
	return d.writeProgress(ctx, d.q(), cr.version, originsStep+cr.name, "", 0, "done")
}

// followOrigins: Eine ältere Instanz derselben Zielversion arbeitet Einträge ab, ohne sie
// festzuhalten. Ein fehlender Eintrag bedeutet dann nichts mehr.
func (d *DB) followOrigins(ctx context.Context) error {
	active := d.replaces()
	if len(active) == 0 {
		return nil
	}
	// Ältere Anwendungsstände arbeiten nichts ab und zählen nicht mit.
	column := fmt.Sprintf("(origins + CASE WHEN schema_version < %d THEN 1 ELSE 0 END)", d.schemaVersion)
	if older, _, err := d.livingInstance(ctx, column, 1); err != nil || older == "" {
		return err
	}
	for _, cr := range active {
		if _, err := d.q().ExecContext(ctx, `DELETE FROM ormpp_migration_progress WHERE version = ? AND step = ?`,
			cr.version, originsStep+cr.name); err != nil {
			return err
		}
	}
	return nil
}
