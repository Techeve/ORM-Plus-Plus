package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// TestMarkierungFindetIhrIssueWieder: Die Zuordnung hängt an der Zeile in der
// Beschreibung - wer sie umbaut, trennt bestehende Zwillinge von ihren
// GitHub-Issues, und der Sync legt alles doppelt an.
func TestMarkierungFindetIhrIssueWieder(t *testing.T) {
	gh := githubIssue{Number: 7, Title: "Absturz beim Start", HTMLURL: "https://github.com/Techeve/ORM-Plus-Plus/issues/7"}
	gh.User.Login = "melderin"

	desc := gitlabDescription(gh)
	if got := markerURL(desc); got != gh.HTMLURL {
		t.Fatalf("markerURL(gitlabDescription(...)) = %q, erwartet %q", got, gh.HTMLURL)
	}
	// Auch wenn jemand die Beschreibung unten ergänzt, hält die Zuordnung.
	if got := markerURL(desc + "\n\nInterner Nachtrag."); got != gh.HTMLURL {
		t.Fatalf("nachtrag zerstört die Zuordnung: %q", got)
	}
	if markerURL("Ein von Hand angelegtes Issue ohne Markierung") != "" {
		t.Fatal("ein Issue ohne Markierung darf keinem GitHub-Issue zugeordnet werden")
	}
}

// TestLeererBodyBleibtLesbar: GitHub-Issues ohne Text sind häufig - die
// Beschreibung darf dann nicht mit einem verwaisten Trenner enden.
func TestLeererBodyBleibtLesbar(t *testing.T) {
	gh := githubIssue{HTMLURL: "https://github.com/Techeve/ORM-Plus-Plus/issues/9"}
	gh.User.Login = "melder"
	if desc := gitlabDescription(gh); strings.Contains(desc, "---") {
		t.Errorf("leerer Body erzeugt verwaisten Trenner:\n%s", desc)
	}
}

// TestAbgleichEndeZuEnde spielt den Abgleich gegen gefälschte GitHub- und
// GitLab-Server durch: ein neues Issue (anlegen), ein auf GitHub
// geschlossenes (schließen), ein unverändertes, ein Pull Request (ignorieren).
func TestAbgleichEndeZuEnde(t *testing.T) {
	twinDesc := gitlabDescription(githubIssue{HTMLURL: "https://github.com/Techeve/ORM-Plus-Plus/issues/1"})
	openTwinDesc := gitlabDescription(githubIssue{HTMLURL: "https://github.com/Techeve/ORM-Plus-Plus/issues/2"})

	var created []string
	var stateEvents []string

	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/Techeve/LCM/issues", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"number": 1, "title": "geschlossen auf GitHub", "state": "closed", "html_url": "https://github.com/Techeve/ORM-Plus-Plus/issues/1"},
			{"number": 2, "title": "unverändert", "state": "open", "html_url": "https://github.com/Techeve/ORM-Plus-Plus/issues/2"},
			{"number": 3, "title": "neu", "state": "open", "html_url": "https://github.com/Techeve/ORM-Plus-Plus/issues/3"},
			{"number": 4, "title": "ein PR", "state": "open", "html_url": "https://github.com/Techeve/ORM-Plus-Plus/pull/4", "pull_request": map[string]any{}},
		})
	})
	mux.HandleFunc("GET /api/v4/projects/techeve%2Flcm/issues", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"iid": 11, "state": "opened", "description": twinDesc},
			{"iid": 12, "state": "opened", "description": openTwinDesc},
		})
	})
	mux.HandleFunc("POST /api/v4/projects/techeve%2Flcm/issues", func(w http.ResponseWriter, r *http.Request) {
		var p map[string]any
		_ = json.NewDecoder(r.Body).Decode(&p)
		created = append(created, p["title"].(string))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"iid": 99}`))
	})
	mux.HandleFunc("PUT /api/v4/projects/techeve%2Flcm/issues/", func(w http.ResponseWriter, r *http.Request) {
		stateEvents = append(stateEvents, r.URL.Path+"?"+r.URL.RawQuery)
		_, _ = w.Write([]byte(`{}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Beide Gegenstellen auf den Testserver biegen: GitHub über einen
	// austauschbaren Basis-Pfad wäre mehr Umbau als die Sache wert - der
	// Client folgt schlicht der URL, also reicht ein Rewrite im Transport.
	orig := httpClient.Transport
	httpClient.Transport = rewriteHost(srv)
	defer func() { httpClient.Transport = orig }()

	sum, err := sync(config{
		GitHubRepo: "Techeve/LCM", GitLabAPI: srv.URL + "/api/v4",
		GitLabProject: "techeve/lcm", Token: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := summary{Seen: 3, Created: 1, Closed: 1, Unchanged: 1}
	if sum != want {
		t.Errorf("summary = %+v, erwartet %+v", sum, want)
	}
	if len(created) != 1 || created[0] != "neu" {
		t.Errorf("angelegt: %v, erwartet nur \"neu\"", created)
	}
	if len(stateEvents) != 1 || !strings.Contains(stateEvents[0], "/11?state_event=close") {
		t.Errorf("zustandswechsel: %v, erwartet close auf iid 11", stateEvents)
	}
}

// rewriteHost lenkt alle Anfragen (github.com wie GitLab) auf den Testserver.
func rewriteHost(srv *httptest.Server) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		req.URL.Scheme = "http"
		req.URL.Host = strings.TrimPrefix(srv.URL, "http://")
		return http.DefaultTransport.RoundTrip(req)
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// fakeHub spielt GitHub und GitLab in einem: die GitHub-Einträge liegen auf
// einer Seite, angelegte GitLab-Issues werden mitgeschrieben.
type fakeHub struct {
	github  []map[string]any
	created []map[string]any
}

func (h *fakeHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasPrefix(r.URL.Path, "/repos/"):
		_ = json.NewEncoder(w).Encode(h.github)
	case r.Method == http.MethodGet:
		_, _ = w.Write([]byte("[]"))
	case r.Method == http.MethodPost:
		var p map[string]any
		_ = json.NewDecoder(r.Body).Decode(&p)
		h.created = append(h.created, p)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"iid": 99}`))
	default:
		_, _ = w.Write([]byte(`{}`))
	}
}

// runSync gleicht gegen den Handler ab. Der Transport ist global, deshalb
// laufen diese Tests nicht parallel.
func runSync(t *testing.T, handler http.Handler) (summary, error) {
	t.Helper()
	srv := httptest.NewServer(handler)
	orig := httpClient.Transport
	httpClient.Transport = rewriteHost(srv)
	t.Cleanup(func() {
		httpClient.Transport = orig
		srv.Close()
	})
	return sync(config{
		GitHubRepo: "Techeve/LCM", GitLabAPI: srv.URL + "/api/v4",
		GitLabProject: "techeve/lcm", Token: "test",
	})
}

func githubEntry(number int, title, body, login string) map[string]any {
	return map[string]any{
		"number": number, "title": title, "body": body, "state": "open",
		"html_url": fmt.Sprintf("https://github.com/Techeve/ORM-Plus-Plus/issues/%d", number),
		"user":     map[string]any{"login": login},
	}
}

// proseOf liefert, was GitLab als Fließtext liest: ohne Codeblöcke und
// Codespannen. Wagenrückläufe und Nullzeichen fallen wie dort vorher weg.
func proseOf(markdown string) string {
	markdown = strings.NewReplacer("\r", "", "\x00", "").Replace(markdown)
	var prose []string
	fence := ""
	for _, line := range strings.Split(markdown, "\n") {
		marks := fenceMarks.FindStringSubmatch(line)
		switch {
		case fence == "" && marks != nil:
			fence = marks[1]
		case fence == "":
			prose = append(prose, codeSpan.ReplaceAllString(line, ""))
		case marks != nil && strings.HasPrefix(marks[1], fence) && strings.TrimSpace(line) == marks[1]:
			fence = ""
		}
	}
	return strings.Join(prose, "\n")
}

var (
	fenceMarks = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})")
	codeSpan   = regexp.MustCompile("`[^`]+`")
	// trigger findet Quick Actions, Erwähnungen und Verweise.
	trigger = regexp.MustCompile(`(?m)^\s*/|@[\w.]|[#!$&]\d|[~%]["\w]|\^alert|GL-\d|\[[a-z_]+:|://|\b[0-9a-f]{7,40}\b`)
)

func TestFremderTextBleibtOhneWirkung(t *testing.T) {
	bodies := map[string]string{
		"befehle und verweise":    "/close\n@all siehe #1 und !2\n/assign @chef",
		"eigener backtick-zaun":   "```\ncode\n```\n/close\n@all",
		"langer zaun":             "``````\n/close",
		"tilden":                  "~~~\n@all\n~~~\n/close",
		"crlf":                    "text\r\n```\r\n/close\r\n@all\r\n",
		"zaun aus crlf-teilen":    "text\n``\r`\n/close",
		"zaun aus einzelnem cr":   "text\r````\r/close",
		"zaun aus nullzeichen":    "text\n``\x00`\n/close",
		"zaun am ende ohne zeile": "/close\n```",
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			hub := &fakeHub{github: []map[string]any{githubEntry(3, "titel", body, "chef")}}
			if _, err := runSync(t, hub); err != nil {
				t.Fatal(err)
			}
			desc := hub.created[0]["description"].(string)
			prose := strings.Replace(proseOf(desc), "GitHub-Issue: https://github.com/", "", 1)
			if found := trigger.FindString(prose); found != "" {
				t.Errorf("%q steht außerhalb des Codeblocks:\n%q", found, desc)
			}
			if got := markerURL(desc); got != hub.github[0]["html_url"] {
				t.Errorf("zuordnung verloren: %q", got)
			}
		})
	}
}

func TestFremderTitelBleibtOhneWirkung(t *testing.T) {
	titles := []string{
		"/close", "  /assign", "@all bitte", "siehe #1", "##12", "a/b#3", "!2 ansehen",
		"GL-7 wieder da", "[issue:4] offen", "~bug und %\"1.0\"", "$5 &3 ^alert#1",
		"https://gitlab.techeve.de/x/y/-/issues/1", "seit 0123456789abcdef0123 kaputt",
	}
	for _, title := range titles {
		t.Run(title, func(t *testing.T) {
			hub := &fakeHub{github: []map[string]any{githubEntry(3, title, "", "melder")}}
			if _, err := runSync(t, hub); err != nil {
				t.Fatal(err)
			}
			got := hub.created[0]["title"].(string)
			if found := trigger.FindString(got); found != "" {
				t.Errorf("titel %q enthält noch %q", got, found)
			}
			// Sichtbar bleibt der Titel unverändert.
			if visible := strings.ReplaceAll(got, "\u2060", ""); visible != title {
				t.Errorf("sichtbarer titel = %q, erwartet %q", visible, title)
			}
		})
	}
}

// pagedHub liefert beide Listen seitenweise mit Link-Kopfzeile, ein Eintrag je
// Seite, und lehnt das Anlegen bestimmter Titel ab.
type pagedHub struct {
	fakeHub
	twins          []map[string]any
	brokenPage     int
	rejected       string
	githubRequests []string
}

func (h *pagedHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasPrefix(r.URL.Path, "/repos/"):
		h.githubRequests = append(h.githubRequests, r.URL.RawQuery)
		h.servePage(w, r, h.github)
	case r.Method == http.MethodGet:
		h.servePage(w, r, h.twins)
	case r.Method == http.MethodPost && h.rejected != "":
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), h.rejected) {
			http.Error(w, "abgelehnt", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		h.fakeHub.ServeHTTP(w, r)
	default:
		h.fakeHub.ServeHTTP(w, r)
	}
}

func (h *pagedHub) servePage(w http.ResponseWriter, r *http.Request, entries []map[string]any) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	page = max(page, 1)
	if page == h.brokenPage && strings.HasPrefix(r.URL.Path, "/repos/") {
		http.Error(w, "rate limit", http.StatusForbidden)
		return
	}
	if page < len(entries) {
		next := *r.URL
		query := next.Query()
		query.Set("page", strconv.Itoa(page+1))
		next.RawQuery = query.Encode()
		scheme := "http"
		if r.Host == "api.github.com" {
			scheme = "https"
		}
		w.Header().Set("Link", fmt.Sprintf(`<%s://%s%s>; rel="next"`, scheme, r.Host, next.RequestURI()))
	}
	_ = json.NewEncoder(w).Encode(entries[min(page-1, len(entries)):min(page, len(entries))])
}

func githubEntries(count int) []map[string]any {
	entries := make([]map[string]any, count)
	for i := range entries {
		entries[i] = githubEntry(i+1, fmt.Sprintf("eintrag %d", i+1), "", "melder")
	}
	return entries
}

func TestAbgleichBlaettertUndArbeitetWeiter(t *testing.T) {
	pullRequest := githubEntry(2, "ein PR", "", "melder")
	pullRequest["pull_request"] = map[string]any{}
	repeated := githubEntries(2)
	twinsFor := func(entries []map[string]any) []map[string]any {
		twins := make([]map[string]any, len(entries))
		for i, e := range entries {
			twins[i] = map[string]any{"iid": i + 1, "state": "opened", "description": markerLine(e["html_url"].(string))}
		}
		return twins
	}
	cases := []struct {
		name    string
		hub     *pagedHub
		created int
		fails   bool
	}{
		{name: "mehr als zehn seiten", hub: &pagedHub{fakeHub: fakeHub{github: githubEntries(12)}}, created: 12},
		{name: "obergrenze", hub: &pagedHub{fakeHub: fakeHub{github: githubEntries(maxGitHubPages + 5)}}, created: maxGitHubPages},
		{name: "pull request", hub: &pagedHub{fakeHub: fakeHub{github: []map[string]any{pullRequest, githubEntry(3, "a", "", "m")}}}, created: 1},
		{name: "doppelt geliefert", hub: &pagedHub{fakeHub: fakeHub{github: append(repeated, repeated[0])}}, created: 2},
		{name: "spätere seite scheitert", hub: &pagedHub{fakeHub: fakeHub{github: githubEntries(5)}, brokenPage: 3}, created: 2, fails: true},
		{name: "ein issue abgelehnt", hub: &pagedHub{fakeHub: fakeHub{github: githubEntries(3)}, rejected: "eintrag 2"}, created: 2, fails: true},
		{name: "viele zwillinge", hub: &pagedHub{fakeHub: fakeHub{github: githubEntries(60)[59:]}, twins: twinsFor(githubEntries(60))}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sum, err := runSync(t, c.hub)
			if (err != nil) != c.fails {
				t.Fatalf("fehler = %v, erwartet fehler: %v", err, c.fails)
			}
			if sum.Created != c.created || len(c.hub.created) != c.created {
				t.Errorf("angelegt = %d (%d Aufrufe), erwartet %d", sum.Created, len(c.hub.created), c.created)
			}
		})
	}
}

func TestZuletztGeaenderteKommenZuerst(t *testing.T) {
	hub := &pagedHub{fakeHub: fakeHub{github: githubEntries(1)}}
	if _, err := runSync(t, hub); err != nil {
		t.Fatal(err)
	}
	query := hub.githubRequests[0]
	if !strings.Contains(query, "sort=updated") || !strings.Contains(query, "direction=desc") {
		t.Errorf("anfrage %q sortiert nicht nach letzter Änderung", query)
	}
}

func TestLangerTitelWirdGekuerzt(t *testing.T) {
	for name, title := range map[string]string{
		"umlaute":             strings.Repeat("ä", 256),
		"verweiszeichen":      strings.Repeat("#", 256),
		"genau an der grenze": strings.Repeat("x", 255),
	} {
		t.Run(name, func(t *testing.T) {
			hub := &fakeHub{github: []map[string]any{githubEntry(1, title, "", "melder")}}
			if _, err := runSync(t, hub); err != nil {
				t.Fatal(err)
			}
			got := hub.created[0]["title"].(string)
			if n := utf8.RuneCountInString(got); n > 255 || !utf8.ValidString(got) || n < 255 {
				t.Errorf("titel hat %d Zeichen, erwartet 255", n)
			}
		})
	}
}

// Das Token darf nur an den Server gehen, der die Liste geliefert hat.
func TestFolgeseiteBleibtBeimSelbenServer(t *testing.T) {
	cases := map[string]struct {
		link, want string
		fails      bool
	}{
		"keine":        {link: ""},
		"nur zurück":   {link: `<https://a.test/x?page=1>; rel="prev"`},
		"weiter":       {link: `<https://a.test/x?page=1>; rel="prev", <https://a.test/x?page=3>; rel="next"`, want: "https://a.test/x?page=3"},
		"fremder host": {link: `<https://b.test/x?page=3>; rel="next"`, fails: true},
		"ohne tls":     {link: `<http://a.test/x?page=3>; rel="next"`, fails: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := nextPage("https://a.test/x?page=2", c.link)
			if got != c.want || (err != nil) != c.fails {
				t.Errorf("nextPage = %q, %v", got, err)
			}
		})
	}
}
