package orm

import "testing"

// Ein Hinweis kommt, wenn die DSN nichts über TLS sagt und die Verbindung zu
// einem anderen Rechner auch ohne zustande käme.
func TestHinweisBeiVerbindungOhneVorgegebenesTLS(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	for dsn, want := range map[string]bool{
		"postgres://u:geheim@db.example.org/x":             true,
		"host=localhost,db.example.org user=u":             true,
		"postgres://u@10.1.2.3:5432/x":                     true,
		"postgres://u@db.example.org/x?sslmode=disable":    false,
		"postgres://u@db.example.org/x?sslmode=require":    false,
		"host=db.example.org sslmode = verify-full user=u": false,
		"postgres://u@localhost/x":                         false,
		"postgres://u@127.0.0.1:5432/x":                    false,
		"postgres://u@[::1]/x":                             false,
		"host=/var/run/postgresql user=u":                  false,
	} {
		cfg, err := pgDriver{dsn: dsn}.poolConfig()
		mussOk(t, err)
		if got := (pgDriver{dsn: dsn}).plaintextByDefault(cfg.ConnConfig); got != want {
			t.Errorf("%s: %v, erwartet %v", dsn, got, want)
		}
	}
	t.Setenv("PGSSLMODE", "disable")
	p := pgDriver{dsn: "postgres://u@db.example.org/x"}
	cfg, err := p.poolConfig()
	mussOk(t, err)
	if p.plaintextByDefault(cfg.ConnConfig) {
		t.Error("PGSSLMODE ist eine Vorgabe")
	}
}
