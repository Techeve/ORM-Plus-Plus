package orm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// textProblem nennt, warum eine Textspalte s nicht auf jedem Backend aufnimmt.
func textProblem(s string) string {
	switch {
	case strings.IndexByte(s, 0) >= 0:
		return "Text mit NUL-Byte lässt sich nicht speichern"
	case !utf8.ValidString(s):
		return "der Text ist kein gültiges UTF-8"
	}
	return ""
}

// checkJSON prüft neues JSON der Anwendung, ehe es in ein json-Feld oder den
// Ereignis-Log geht.
func checkJSON(name string, data []byte) error {
	if err := checkEncodable(name, data); err != nil {
		return err
	}
	return checkMembers(name, data)
}

// checkMembers lehnt doppelte Schlüssel ab: Welcher gilt, ist offen, und eine
// Verified-Zeile ließe sich damit nicht versiegeln.
func checkMembers(name string, data []byte) error {
	if textMembers(data) < 2 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil || textMembers(data) == decodedMembers(v) {
		return nil
	}
	return fmt.Errorf("%w: %s: ein JSON-Schlüssel kommt doppelt vor", ErrInvalidValue, name)
}

// checkEncodable prüft, was auch für schon gespeichertes JSON gilt.
func checkEncodable(name string, data []byte) error {
	problem := documentProblem(data)
	if problem == "" && escapedNUL(data) {
		problem = "Text mit NUL-Byte lässt sich nicht speichern"
	}
	if problem != "" {
		return fmt.Errorf("%w: %s: %s", ErrInvalidValue, name, problem)
	}
	return nil
}

// documentProblem nennt, warum sich das Dokument als Ganzes nicht speichern lässt.
func documentProblem(data []byte) string {
	switch {
	case !utf8.Valid(data):
		return "der Text ist kein gültiges UTF-8"
	case jsonDepth(data) > maxJSONDepth:
		return fmt.Sprintf("mehr als %d Ebenen verschachtelt", maxJSONDepth)
	}
	return ""
}

// jsonDepth ist die größte Verschachtelung in gültigem JSON.
func jsonDepth(data []byte) (deepest int) {
	depth, quoted := 0, false
	for i := 0; i < len(data); i++ {
		switch c := data[i]; {
		case quoted && c == '\\':
			i++
		case c == '"':
			quoted = !quoted
		case quoted:
		case c == '{' || c == '[':
			depth++
			deepest = max(deepest, depth)
		case c == '}' || c == ']':
			depth--
		}
	}
	return deepest
}

// escapedNUL: Ein Text in diesem gültigen JSON enthält das Zeichen NUL.
func escapedNUL(data []byte) bool {
	for {
		i := bytes.IndexByte(data, '\\')
		if i < 0 || i+1 >= len(data) {
			return false
		}
		if bytes.HasPrefix(data[i+1:], []byte("u0000")) {
			return true
		}
		data = data[i+2:] // auch \\ ist damit verbraucht
	}
}
