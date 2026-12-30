package orm

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Prefix: der Wert beginnt mit text, ohne Unterscheidung von Groß- und
// Kleinschreibung. Mit dem Tag orm:"prefix" trägt ein Index die Bedingung.
func Prefix(field, text string) Cond { return Cond{op: "prefix", field: field, value: text} }

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// prefixSQL: den Bereich beantwortet der Index, sein Schlüssel faltet aber nur
// ASCII. Ab dem ersten anderen Zeichen prüft deshalb der Mustervergleich.
func prefixSQL(dial dialect, col, text string) (string, []any) {
	if text == "" {
		return fmt.Sprintf("%q IS NOT NULL", col), nil
	}
	head := asciiHead(text)
	var parts []string
	var args []any
	if head != "" {
		key := dial.prefixKey(col)
		parts = append(parts, key+" >= ?", key+" < ?")
		args = append(args, head, afterPrefix(head))
	}
	if len(head) != len(text) {
		parts = append(parts, dial.like(col))
		args = append(args, likeEscaper.Replace(text)+"%")
	}
	return "(" + strings.Join(parts, " AND ") + ")", args
}

// afterPrefix ist die kleinste Zeichenfolge hinter allen mit dem Anfang head (ASCII).
func afterPrefix(head string) string {
	last := len(head) - 1
	next := rune(head[last]) + 1
	if next == 'A' { // NOCASE und lower kennen keine Großbuchstaben: hinter "@" folgt "["
		next = 'Z' + 1
	}
	return head[:last] + string(next)
}

// asciiHead ist der Anfang bis zum ersten Nicht-ASCII-Zeichen, klein.
func asciiHead(text string) string {
	if end := strings.IndexFunc(text, func(r rune) bool { return r >= utf8.RuneSelf }); end >= 0 {
		text = text[:end]
	}
	return strings.ToLower(text)
}
