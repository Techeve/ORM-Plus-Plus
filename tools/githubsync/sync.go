package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

type config struct {
	GitHubRepo    string // "Techeve/ORM-Plus-Plus"
	GitLabAPI     string // "https://gitlab.techeve.de/api/v4"
	GitLabProject string // "techeve/orm-plus-plus" (wird URL-kodiert)
	Token         string
}

func configFromEnv() (config, error) {
	cfg := config{
		GitHubRepo:    os.Getenv("GITHUB_REPO"),
		GitLabAPI:     os.Getenv("CI_API_V4_URL"),
		GitLabProject: os.Getenv("GITLAB_MIRROR_PROJECT"),
		Token:         os.Getenv("ISSUE_SYNC_TOKEN"),
	}
	for name, v := range map[string]string{
		"GITHUB_REPO": cfg.GitHubRepo, "CI_API_V4_URL": cfg.GitLabAPI,
		"GITLAB_MIRROR_PROJECT": cfg.GitLabProject, "ISSUE_SYNC_TOKEN": cfg.Token,
	} {
		if v == "" {
			return cfg, fmt.Errorf("umgebungsvariable %s fehlt", name)
		}
	}
	return cfg, nil
}

// githubIssue ist der Ausschnitt der GitHub-Antwort, den der Abgleich braucht.
// PullRequest dient nur der Aussonderung: GitHubs Issue-API liefert auch
// Pull Requests, die hier nichts verloren haben.
type githubIssue struct {
	Number      int                    `json:"number"`
	Title       string                 `json:"title"`
	Body        string                 `json:"body"`
	State       string                 `json:"state"` // "open" | "closed"
	HTMLURL     string                 `json:"html_url"`
	User        struct{ Login string } `json:"user"`
	PullRequest *struct{}              `json:"pull_request"`
}

type gitlabIssue struct {
	IID         int    `json:"iid"`
	State       string `json:"state"` // "opened" | "closed"
	Description string `json:"description"`
}

type summary struct{ Seen, Created, Closed, Reopened, Unchanged int }

// markerLine ist die Zuordnungszeile in der GitLab-Beschreibung. Sie steht am
// Anfang, damit sie auch dann erhalten bleibt, wenn jemand die Beschreibung
// unten ergänzt.
func markerLine(htmlURL string) string {
	return "GitHub-Issue: " + htmlURL
}

// markerURL liest die zugeordnete GitHub-URL aus einer GitLab-Beschreibung -
// oder "", wenn das Issue nicht aus dem Sync stammt.
func markerURL(description string) string {
	for _, line := range strings.Split(description, "\n") {
		if rest, found := strings.CutPrefix(strings.TrimSpace(line), "GitHub-Issue: "); found {
			return strings.TrimSpace(rest)
		}
	}
	return ""
}

// gitlabDescription baut die Beschreibung des GitLab-Zwillings: Zuordnung und
// Herkunft zuerst, dann der GitHub-Text wörtlich als Codeblock.
func gitlabDescription(gh githubIssue) string {
	head := markerLine(gh.HTMLURL) + "\n\n_Von " + inlineCode(gh.User.Login) + " auf GitHub gemeldet - Diskussion bitte dort._\n"
	if strings.TrimSpace(gh.Body) == "" {
		return head
	}
	return head + "\n---\n\n" + codeBlock(gh.Body)
}

// sync gleicht jedes Issue für sich ab: Ein Fehlschlag hält die übrigen nicht
// auf und wird am Ende gemeldet.
func sync(cfg config) (summary, error) {
	var sum summary
	ghIssues, githubErr := fetchGitHubIssues(cfg)
	known, err := fetchSyncedGitLabIssues(cfg)
	if err != nil {
		// Ohne vollständige Zwillingsliste entstünden Dubletten.
		return sum, errors.Join(githubErr, err)
	}

	failures := []error{githubErr}
	// Ändert sich beim Blättern die Reihenfolge, kommt ein Eintrag doppelt.
	done := map[string]bool{}
	for _, gh := range ghIssues {
		if gh.PullRequest != nil || done[gh.HTMLURL] {
			continue // Pull Requests sind keine Issues
		}
		done[gh.HTMLURL] = true
		sum.Seen++
		if err := syncIssue(cfg, gh, known, &sum); err != nil {
			failures = append(failures, fmt.Errorf("issue #%d %w", gh.Number, err))
		}
	}
	return sum, errors.Join(failures...)
}

func syncIssue(cfg config, gh githubIssue, known map[string]gitlabIssue, sum *summary) error {
	twin, exists := known[gh.HTMLURL]
	switch {
	case !exists:
		return counted(&sum.Created, "anlegen", createGitLabIssue(cfg, gh))
	case gh.State == "closed" && twin.State == "opened":
		return counted(&sum.Closed, "schließen", setGitLabIssueState(cfg, twin.IID, "close"))
	case gh.State == "open" && twin.State == "closed":
		return counted(&sum.Reopened, "wieder öffnen", setGitLabIssueState(cfg, twin.IID, "reopen"))
	}
	sum.Unchanged++
	return nil
}

func counted(counter *int, action string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	*counter++
	return nil
}

var httpClient = &http.Client{Timeout: 30 * time.Second}

// maxGitHubPages bleibt unter den 60 anonymen Anfragen, die GitHub je Stunde erlaubt.
const maxGitHubPages = 50

// fetchGitHubIssues liest die Issues (offen und geschlossen) des öffentlichen
// Repos ohne Token, zuletzt geänderte zuerst: So liegt alles, was Arbeit macht,
// vor der Obergrenze. Scheitert eine Seite, bleiben die schon gelesenen.
func fetchGitHubIssues(cfg config) ([]githubIssue, error) {
	var all []githubIssue
	u := fmt.Sprintf("https://api.github.com/repos/%s/issues?state=all&sort=updated&direction=desc&per_page=100", cfg.GitHubRepo)
	for page := 1; u != ""; page++ {
		if page > maxGitHubPages {
			fmt.Fprintln(os.Stderr, "Hinweis: Seitengrenze erreicht, lange unveränderte Einträge bleiben außen vor.")
			break
		}
		var batch []githubIssue
		next, err := getPage(u, "", &batch)
		if err != nil {
			return all, fmt.Errorf("github-issues laden: %w", err)
		}
		all, u = append(all, batch...), next
	}
	return all, nil
}

// fetchSyncedGitLabIssues liefert alle bereits synchronisierten Zwillinge,
// adressiert über die GitHub-URL aus der Markierungszeile.
func fetchSyncedGitLabIssues(cfg config) (map[string]gitlabIssue, error) {
	known := map[string]gitlabIssue{}
	u := fmt.Sprintf("%s/projects/%s/issues?labels=github&state=all&per_page=100", cfg.GitLabAPI, url.PathEscape(cfg.GitLabProject))
	for u != "" {
		var batch []gitlabIssue
		next, err := getPage(u, cfg.Token, &batch)
		if err != nil {
			return nil, fmt.Errorf("gitlab-issues laden: %w", err)
		}
		for _, issue := range batch {
			if marker := markerURL(issue.Description); marker != "" {
				known[marker] = issue
			}
		}
		u = next
	}
	return known, nil
}

func createGitLabIssue(cfg config, gh githubIssue) error {
	payload := map[string]any{
		"title":       shortTitle(plainTitle(gh.Title)),
		"description": gitlabDescription(gh),
		"labels":      "github",
	}
	iid, err := postJSON(cfg, fmt.Sprintf("%s/projects/%s/issues", cfg.GitLabAPI, url.PathEscape(cfg.GitLabProject)), payload)
	if err != nil {
		return err
	}
	// Ein auf GitHub bereits geschlossenes Issue kommt geschlossen an - sonst
	// stünde es in GitLab offen, obwohl es nie offen zu bearbeiten war.
	if gh.State == "closed" {
		return setGitLabIssueState(cfg, iid, "close")
	}
	return nil
}

func setGitLabIssueState(cfg config, iid int, event string) error {
	u := fmt.Sprintf("%s/projects/%s/issues/%d?state_event=%s", cfg.GitLabAPI, url.PathEscape(cfg.GitLabProject), iid, event)
	req, err := http.NewRequest(http.MethodPut, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("PRIVATE-TOKEN", cfg.Token)
	return doExpectOK(req)
}

// getPage liest eine Seite und liefert die Adresse der folgenden, sonst "".
func getPage(u, token string, into any) (string, error) {
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.Header.Set("PRIVATE-TOKEN", token)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return "", fmt.Errorf("%s: HTTP %d: %s", u, resp.StatusCode, body)
	}
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		return "", err
	}
	return nextPage(u, resp.Header.Get("Link"))
}

var nextLink = regexp.MustCompile(`<([^>]*)>\s*;[^,]*rel="next"`)

// nextPage liest die Folgeseite aus der Link-Kopfzeile. Sie muss beim selben
// Server liegen, weil das Token mitgeht.
func nextPage(current, link string) (string, error) {
	match := nextLink.FindStringSubmatch(link)
	if match == nil {
		return "", nil
	}
	from, err := url.Parse(current)
	if err != nil {
		return "", err
	}
	to, err := url.Parse(match[1])
	if err != nil {
		return "", err
	}
	if to.Scheme != from.Scheme || to.Host != from.Host {
		return "", fmt.Errorf("folgeseite %s liegt auf einem anderen server", match[1])
	}
	return match[1], nil
}

// postJSON legt an und liefert die IID des erzeugten Issues.
func postJSON(cfg config, u string, payload map[string]any) (int, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	req.Header.Set("PRIVATE-TOKEN", cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return 0, fmt.Errorf("%s: HTTP %d: %s", u, resp.StatusCode, body)
	}
	var created struct {
		IID int `json:"iid"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return 0, err
	}
	return created.IID, nil
}

func doExpectOK(req *http.Request) error {
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return fmt.Errorf("%s: HTTP %d: %s", req.URL, resp.StatusCode, body)
	}
	return nil
}
