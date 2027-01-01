package orm

import (
	"fmt"
	"io"
)

// maxRecordBytes ist die größte Länge eines Satzes im Strom.
const maxRecordBytes = 64 << 20

var errRecordTooLarge = fmt.Errorf("%w: Satz ist größer als %d MiB", ErrInvalidExport, maxRecordBytes>>20)

// recordReader reicht dem Decoder höchstens so weit, wie ein Satz lang sein darf,
// und hält die Bytes, bis sie abgenommen sind.
type recordReader struct {
	r          io.Reader
	max        int64  // Länge eines Satzes
	tail       []byte // gelesen, noch nicht abgenommen
	from, read int64  // Offsets vom Anfang von tail und vom Ende des Gelesenen
}

func (r *recordReader) Read(p []byte) (int, error) {
	room := r.from + r.max + 1 - r.read // +1: der Umbruch davor
	if room <= 0 {
		return 0, errRecordTooLarge
	}
	n, err := r.r.Read(p[:min(int64(len(p)), room)])
	r.tail = append(r.tail, p[:n]...)
	r.read += int64(n)
	return n, err
}

// take nimmt die Bytes bis zum Offset end ab: den Satz samt Leerraum davor.
func (r *recordReader) take(end int64) []byte {
	segment := r.tail[:end-r.from]
	r.tail, r.from = r.tail[end-r.from:], end
	return segment
}
