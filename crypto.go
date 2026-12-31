package orm

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
)

// KeyProvider liefert den aktuellen Schreib-Schlüssel und löst Key-IDs beim
// Lesen auf — rotationsfähig von Tag 1: jeder Ciphertext trägt die ID des
// benutzten Schlüssels, Rotation erfolgt lazy beim nächsten Schreiben.
type KeyProvider interface {
	CurrentKey() (id string, key []byte, err error)
	Key(id string) ([]byte, error)
}

// StaticKey ist der einfachste Provider: genau ein Schlüssel (32 Bytes, AES-256).
func StaticKey(key []byte) KeyProvider { return staticKey{key: key} }

type staticKey struct{ key []byte }

func (s staticKey) CurrentKey() (string, []byte, error) {
	if len(s.key) != 32 {
		return "", nil, fmt.Errorf("orm: StaticKey braucht 32 Bytes (AES-256), hat %d", len(s.key))
	}
	return "static", s.key, nil
}

func (s staticKey) Key(id string) ([]byte, error) {
	if id != "static" {
		return nil, fmt.Errorf("orm: unbekannte Key-ID %q", id)
	}
	if len(s.key) != 32 {
		return nil, fmt.Errorf("orm: StaticKey braucht 32 Bytes (AES-256), hat %d", len(s.key))
	}
	return s.key, nil
}

// Encryption aktiviert die Feld-Verschlüsselung. Pflicht, sobald ein Model
// encrypted-Felder deklariert (sonst schlägt Migrate fehl).
func Encryption(p KeyProvider, opts ...EncryptionOption) OpenOption {
	return func(o *openOptions) {
		o.keys = p
		for _, opt := range opts {
			opt(o)
		}
	}
}

// EncryptionOption konfiguriert Encryption.
type EncryptionOption func(*openOptions)

// RequireBound lehnt verschlüsselte Werte ab, die nicht an ihre Stelle
// gebunden sind — sonst ließe sich ein alter Wert weiterhin in eine andere
// Zeile kopieren. Einschalten, sobald der Bestand umgestellt ist; Migrate
// meldet ErrUnboundCiphertext, falls noch etwas fehlt.
func RequireBound() EncryptionOption {
	return func(o *openOptions) { o.requireBound = true }
}

// Ciphertext-Layout: Version | len(keyID) | keyID | Nonce(12) | AES-256-GCM(Plaintext).
const (
	cipherUnbound = 0x01 // öffnet überall; nur noch aus älteren Bibliotheksständen
	cipherBound   = 0x02 // öffnet nur an der Stelle, für die er geschrieben wurde
)

// cellRef ist die Stelle, an der ein Wert liegt. Ist sie Teil der Prüfsumme,
// fällt auf, wenn jemand Ciphertext in eine andere Zeile oder Spalte kopiert.
type cellRef struct {
	table  string
	tenant string // leer bei TenantFree
	pk     string
}

func (m *model) cell(tenant ID, pk string) cellRef {
	c := cellRef{table: m.table, pk: pk}
	if m.tenanted() {
		c.tenant = tenant.String()
	}
	return c
}

// aad kodiert mit Längen: sonst ergäben ("ab","c") und ("a","bc") dasselbe.
func (c cellRef) aad(column string) ([]byte, error) {
	if c.table == "" || c.pk == "" {
		return nil, fmt.Errorf("orm: Spalte %s: Zeile des verschlüsselten Werts ist unbekannt", column)
	}
	out := []byte{cipherBound}
	for _, part := range []string{c.table, column, c.tenant, c.pk} {
		out = binary.BigEndian.AppendUint32(out, uint32(len(part)))
		out = append(out, part...)
	}
	return out, nil
}

func encryptValue(p KeyProvider, plain []byte, cell cellRef, column string) ([]byte, error) {
	aad, err := cell.aad(column)
	if err != nil {
		return nil, err
	}
	return sealValue(p, plain, cipherBound, aad)
}

// errKeyMissing: Der Wert lässt sich gerade nicht lesen, er kann heil sein.
var errKeyMissing = errors.New("Schlüssel nicht verfügbar")

func sealValue(p KeyProvider, plain []byte, version byte, aad []byte) ([]byte, error) {
	id, key, err := p.CurrentKey()
	if err != nil {
		return nil, err
	}
	if len(id) == 0 || len(id) > 255 {
		return nil, fmt.Errorf("orm: Key-ID %q muss 1–255 Bytes lang sein", id)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("orm: Verschlüsselung: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	out := make([]byte, 0, 2+len(id)+len(nonce)+len(plain)+gcm.Overhead())
	out = append(out, version, byte(len(id)))
	out = append(out, id...)
	out = append(out, nonce...)
	return gcm.Seal(out, nonce, plain, aad), nil
}

// looksEncrypted erkennt den Aufbau eines Ciphertexts, ohne ihn zu öffnen:
// Version, lesbare Key-ID, Platz für Nonce und Prüfsumme.
func looksEncrypted(blob []byte) bool {
	const nonceAndTag = 12 + 16
	if len(blob) < 2 || blob[0] != cipherUnbound && blob[0] != cipherBound {
		return false
	}
	idLen := int(blob[1])
	if idLen == 0 || len(blob) < 2+idLen+nonceAndTag {
		return false
	}
	for _, c := range blob[2 : 2+idLen] {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

func decryptValue(p KeyProvider, blob []byte, cell cellRef, column string) ([]byte, error) {
	if len(blob) < 2 {
		return nil, fmt.Errorf("orm: Ciphertext beschädigt")
	}
	var aad []byte
	switch blob[0] {
	case cipherUnbound:
	case cipherBound:
		var err error
		if aad, err = cell.aad(column); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("orm: unbekanntes Ciphertext-Format %#x", blob[0])
	}
	idLen := int(blob[1])
	if len(blob) < 2+idLen {
		return nil, fmt.Errorf("orm: Ciphertext beschädigt")
	}
	id := string(blob[2 : 2+idLen])
	key, err := p.Key(id)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errKeyMissing, err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	rest := blob[2+idLen:]
	if len(rest) < gcm.NonceSize() {
		return nil, fmt.Errorf("orm: Ciphertext beschädigt")
	}
	plain, err := gcm.Open(nil, rest[:gcm.NonceSize()], rest[gcm.NonceSize():], aad)
	if err != nil {
		return nil, fmt.Errorf("orm: Entschlüsselung fehlgeschlagen — falscher Schlüssel (%q), Wert beschädigt oder von einer anderen Stelle kopiert: %w", id, err)
	}
	return plain, nil
}
