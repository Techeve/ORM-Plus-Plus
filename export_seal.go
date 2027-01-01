package orm

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
)

// exportKeyInfo trennt den Schlüssel der Unterschrift von allen anderen.
const exportKeyInfo = "ormpp export v1"

// exportMinKeyLen: Ein eigener KeyProvider darf AES-128 liefern, der Export muss dort weiter gehen.
const exportMinKeyLen = 16

// exportSeal ist die Unterschrift in der Schlusszeile eines Auszugs: eine Prüfsumme
// mit Schlüssel über den Tenant und alle Bytes davor.
type exportSeal struct {
	KeyID string `json:"key_id,omitempty"`
	// KeyCheck unterscheidet zwei Schlüssel unter derselben Key-ID (etwa StaticKey).
	KeyCheck []byte `json:"key_check,omitempty"`
	MAC      []byte `json:"mac,omitempty"`
}

type exportEnd struct {
	Type string `json:"type"`
	exportSeal
}

// exportSigner liefert, was Unterschriften dieser Anlage brauchen; ohne Schlüssel nil.
func (d *DB) exportSigner() (*exportSigner, error) {
	keys, _ := d.integrityProvider()
	if keys == nil {
		return nil, nil
	}
	id, master, err := keys.CurrentKey()
	if err != nil {
		return nil, fmt.Errorf("orm: Schlüssel für die Unterschrift: %w", err)
	}
	if len(master) < exportMinKeyLen {
		return nil, fmt.Errorf("orm: Schlüssel für die Unterschrift hat %d Bytes, braucht %d", len(master), exportMinKeyLen)
	}
	return &exportSigner{keyID: id, key: deriveKey(master, exportKeyInfo)}, nil
}

type exportSigner struct {
	keyID string
	key   []byte
}

// seal unterschreibt die Prüfsumme des Stroms; ohne Schlüssel bleibt die Unterschrift leer.
func (s *exportSigner) seal(tenant ID, digest []byte) exportSeal {
	if s == nil {
		return exportSeal{}
	}
	return exportSeal{KeyID: s.keyID, KeyCheck: keyCheck(s.key), MAC: exportMAC(s.key, tenant, digest)}
}

func keyCheck(key []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(exportKeyInfo + " key"))
	return mac.Sum(nil)[:8]
}

func exportMAC(key []byte, tenant ID, digest []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(tenant[:])
	mac.Write(digest)
	return mac.Sum(nil)
}

// checkSeal prüft die Unterschrift. Passt sie bei bekanntem Schlüssel nicht, hilft
// auch AllowUnsigned nicht; eine Anlage ohne Schlüssel kann nichts prüfen.
func (d *DB) checkSeal(seal exportSeal, tenant ID, digest []byte, allowUnsigned bool) error {
	keys, _ := d.integrityProvider()
	if keys == nil {
		return nil
	}
	reason := "der Auszug trägt keine Unterschrift"
	if seal.KeyID != "" {
		master, err := keys.Key(seal.KeyID)
		switch key := deriveKey(master, exportKeyInfo); {
		case err != nil:
			reason = err.Error()
		case !hmac.Equal(keyCheck(key), seal.KeyCheck):
			reason = fmt.Sprintf("Key-ID %q steht hier für einen anderen Schlüssel", seal.KeyID)
		case !hmac.Equal(exportMAC(key, tenant, digest), seal.MAC):
			return invalidExport("die Unterschrift passt nicht zum Inhalt")
		default:
			return nil
		}
	}
	if allowUnsigned {
		return nil
	}
	return invalidExport("%s — mit orm.AllowUnsigned() bewusst zulassen", reason)
}
