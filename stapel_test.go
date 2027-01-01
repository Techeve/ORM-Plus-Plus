package orm

import (
	"slices"
	"strings"
	"testing"
)

// Eine Anweisung trägt höchstens rowsPerInsert Zeilen und batchBytes, mindestens aber eine.
func TestStapelNachZeilenUndBytes(t *testing.T) {
	t.Parallel()
	laengen := func(rows [][]any) (n []int) {
		for batch := range insertBatches(rows) {
			n = append(n, len(batch))
		}
		return n
	}
	klein, halb := []any{"x", int64(1), nil}, []any{strings.Repeat("x", batchBytes/2), []byte("y")}
	riesig := []any{make([]byte, batchBytes+1)}
	faelle := map[string]struct {
		rows [][]any
		soll []int
	}{
		"nach Zeilen": {slices.Repeat([][]any{klein}, rowsPerInsert+1), []int{rowsPerInsert, 1}},
		"nach Bytes":  {[][]any{halb, halb, halb}, []int{1, 1, 1}},
		"zu groß":     {[][]any{klein, riesig, klein}, []int{1, 1, 1}},
		"keine":       {nil, nil},
	}
	for name, f := range faelle {
		if got := laengen(f.rows); !slices.Equal(got, f.soll) {
			t.Errorf("%s: %v, erwartet %v", name, got, f.soll)
		}
	}
}
