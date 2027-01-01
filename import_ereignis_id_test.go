package orm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

// haltLeser führt beim Einspielen einmal tu aus, sobald nur noch rest Bytes offen sind.
type haltLeser struct {
	*bytes.Reader
	rest        int
	einspielend bool
	tu          func()
}

func (h *haltLeser) Seek(offset int64, whence int) (int64, error) {
	h.einspielend = h.einspielend || whence == io.SeekStart
	return h.Reader.Seek(offset, whence)
}

func (h *haltLeser) Read(p []byte) (int, error) {
	if h.einspielend && h.tu != nil {
		if offen := h.Len() - h.rest; offen > 0 {
			p = p[:min(len(p), offen)]
		} else {
			tu := h.tu
			h.tu = nil
			tu()
		}
	}
	return h.Reader.Read(p)
}

// Von zwei gleichzeitigen Importen mit denselben Ereignis-IDs gelingt der, der zuerst fertig ist.
// Der andere hat dann schon geschrieben und zählt für den ersten nicht.
func TestGleichzeitigeImporteTeilenKeineEreignisID(t *testing.T) {
	t.Parallel()
	bg := context.Background()
	const stapel = 5
	strom, agg := ticketAuszug(t, stapel)
	zweiter := strings.ReplaceAll(strom, agg.String(), NewID().String())
	db := mussStarten(t, newTestStore(t), func(db *DB) { Register[Ticket](db, EventSourced(), ticketEvents()) })
	db.importBatch = stapel
	a, b := neuerTenant(t, db, "A"), neuerTenant(t, db, "B")

	steht, weiter, fertig := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var fehlerA error
	leserA := &haltLeser{Reader: bytes.NewReader([]byte(strom)), rest: 10, tu: func() {
		close(steht) // der erste Stapel ist geschrieben
		<-weiter
	}}
	gestartet := false
	leserB := &haltLeser{Reader: bytes.NewReader([]byte(zweiter)), rest: len(zweiter), tu: func() {
		gestartet = true
		go func() { fertig <- db.Tenants().Import(bg, a, leserA, AllowUnsigned()) }()
		select {
		case <-steht:
		case fehlerA = <-fertig:
			fertig <- fehlerA
		}
	}}
	fehlerB := db.Tenants().Import(bg, b, leserB, AllowUnsigned())
	close(weiter)
	if !gestartet {
		t.Fatalf("Import B: %v", fehlerB)
	}
	fehlerA = <-fertig

	mussOk(t, fehlerB)
	if !errors.Is(fehlerA, ErrUniqueConflict) {
		t.Errorf("Import A: %v, erwartet ErrUniqueConflict", fehlerA)
	}
	info, err := db.Tenants().Get(bg, a)
	mussOk(t, err)
	if nA, nB := zaehle(t, db, "ticket_events", a), zaehle(t, db, "ticket_events", b); nA != 0 || nB != stapel+1 ||
		info.Status != "importing" {
		t.Errorf("Ereignisse A=%d B=%d, Status A %q", nA, nB, info.Status)
	}
}
