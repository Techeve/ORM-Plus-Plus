package main

// Titel, Text und Name aus GitHub sind fremde Eingaben. In GitLab sollen sie
// nur zu lesen sein - ohne Quick Actions, Erwähnungen oder Verweise.

import (
	"regexp"
	"strings"
)

// wordJoiner ist unsichtbar und trennt ein Verweiszeichen von dem, was folgt.
const wordJoiner = "\u2060"

var (
	// referenceStart trifft Verweis-Präfixe, URL-Schemata und Stücke von Commit-Hashes.
	referenceStart = regexp.MustCompile(`(?i)[@#!$%&~^\[:]|gl-|[0-9a-f]{6}`)
	backtickRuns   = regexp.MustCompile("`+")
	// GitLab streicht Wagenrückläufe vor dem Lesen; dabei darf kein neuer Zaun entstehen.
	plainLines = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\x00", "")
)

// plainTitle entschärft den Titel, denn Titel kennen keine Codeblöcke.
func plainTitle(title string) string {
	title = referenceStart.ReplaceAllString(title, "${0}"+wordJoiner)
	if strings.HasPrefix(strings.TrimSpace(title), "/") {
		return wordJoiner + title
	}
	return title
}

// maxTitleRunes ist GitLabs Grenze; längere Titel werden abgelehnt.
const maxTitleRunes = 255

func shortTitle(title string) string {
	if runes := []rune(title); len(runes) > maxTitleRunes {
		return string(runes[:maxTitleRunes])
	}
	return title
}

// codeBlock setzt den Text in einen Zaun, den er selbst nicht schließen kann.
func codeBlock(text string) string {
	text = plainLines.Replace(text)
	length := 3
	for _, run := range backtickRuns.FindAllString(text, -1) {
		length = max(length, len(run)+1)
	}
	fence := strings.Repeat("`", length)
	return fence + "text\n" + strings.TrimRight(text, "\n") + "\n" + fence + "\n"
}

// inlineCode verhindert, dass ein GitHub-Name in GitLab jemanden erwähnt.
func inlineCode(name string) string {
	return "`" + strings.NewReplacer("`", "", "\r", "", "\n", "").Replace(name) + "`"
}
