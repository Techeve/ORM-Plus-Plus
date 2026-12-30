package orm

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

// checkThenReplay lässt check den ganzen Strom lesen und liefert ihn danach noch
// einmal; done räumt auf. Ein nicht spulbarer Strom wandert dafür in eine
// Zwischendatei. Er enthält die verschlüsselten Felder im Klartext, auf die
// Platte kommt er deshalb nur mit einem Schlüssel, den allein der Speicher kennt.
func checkThenReplay(r io.Reader, check func(io.Reader) error) (replay io.Reader, done func(), err error) {
	if s, ok := r.(io.ReadSeeker); ok {
		if start, err := s.Seek(0, io.SeekCurrent); err == nil {
			if err := check(s); err != nil {
				return nil, nil, err
			}
			_, err = s.Seek(start, io.SeekStart)
			return s, func() {}, err
		}
	}
	spool, err := newSpool()
	if err != nil {
		return nil, nil, fmt.Errorf("orm: Import: Zwischendatei anlegen (ohne sie braucht es einen io.ReadSeeker): %w", err)
	}
	if err = check(io.TeeReader(r, spool)); err == nil {
		replay, err = spool.replay()
	}
	if err != nil {
		spool.remove()
		return nil, nil, err
	}
	return replay, spool.remove, nil
}

const spoolBlock = 64 << 10

// spool ist eine Zwischendatei aus AES-GCM-Blöcken: je Block Länge und Chiffrat,
// die Nonce zählt die Blöcke.
type spool struct {
	file   *os.File
	aead   cipher.AEAD
	buf    []byte // gelesen bzw. geschrieben wird blockweise
	blocks uint64
}

func newSpool() (*spool, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	file, err := os.CreateTemp("", "ormpp-import-*") // Rechte 0600
	if err != nil {
		return nil, err
	}
	return &spool{file: file, aead: aead}, nil
}

func (s *spool) remove() {
	_ = s.file.Close()
	_ = os.Remove(s.file.Name())
}

func (s *spool) nonce() []byte {
	nonce := make([]byte, s.aead.NonceSize())
	binary.BigEndian.PutUint64(nonce, s.blocks)
	s.blocks++
	return nonce
}

func (s *spool) Write(p []byte) (int, error) {
	s.buf = append(s.buf, p...)
	for len(s.buf) >= spoolBlock {
		if err := s.seal(s.buf[:spoolBlock]); err != nil {
			return 0, err
		}
		s.buf = s.buf[spoolBlock:]
	}
	return len(p), nil
}

func (s *spool) seal(plain []byte) error {
	sealed := s.aead.Seal(make([]byte, 4), s.nonce(), plain, nil)
	binary.BigEndian.PutUint32(sealed, uint32(len(sealed)-4))
	_, err := s.file.Write(sealed)
	return err
}

// replay schließt das Schreiben ab; danach liest spool die Datei von vorn.
func (s *spool) replay() (io.Reader, error) {
	if len(s.buf) > 0 {
		if err := s.seal(s.buf); err != nil {
			return nil, err
		}
	}
	s.buf, s.blocks = nil, 0
	_, err := s.file.Seek(0, io.SeekStart)
	return s, err
}

func (s *spool) Read(p []byte) (int, error) {
	if len(s.buf) == 0 {
		if err := s.open(); err != nil {
			return 0, err
		}
	}
	n := copy(p, s.buf)
	s.buf = s.buf[n:]
	return n, nil
}

// open entschlüsselt den nächsten Block; am Ende io.EOF.
func (s *spool) open() error {
	var size [4]byte
	if _, err := io.ReadFull(s.file, size[:]); err != nil {
		return err
	}
	sealed := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(s.file, sealed); err != nil {
		return fmt.Errorf("orm: Import: Zwischendatei: %w", err)
	}
	plain, err := s.aead.Open(sealed[:0], s.nonce(), sealed, nil)
	s.buf = plain
	return err
}
