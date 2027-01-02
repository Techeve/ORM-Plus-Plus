package orm

import (
	"slices"
	"strings"
	"testing"
)

// deklariert prüft Modelle wie Migrate, ohne eine Datenbank anzulegen.
func deklariert(registrieren ...func(*DB)) error {
	db := &DB{reg: newRegistry(), regions: map[string]bool{}}
	for _, r := range registrieren {
		r(db)
	}
	if err := db.reg.resolve(); err != nil {
		return err
	}
	return db.checkTableNames()
}

func crudModell[T any](opts ...ModelOption) func(*DB) {
	return func(db *DB) { Register[T](db, CRUD(), opts...) }
}

func ticketMitOptionen(opts ...ModelOption) func(*DB) {
	return func(db *DB) { Register[Ticket](db, EventSourced(), append(opts, ticketEvents())...) }
}

func mitRegionen(db *DB) { Topology(db, Region("eu"), Region("na")) }

// ablehnung erwartet eine Meldung mit allen Teilen, in jeder Reihenfolge der Registrierung.
func ablehnung(t *testing.T, modelle []func(*DB), teile ...string) {
	t.Helper()
	umgekehrt := slices.Clone(modelle)
	slices.Reverse(umgekehrt)
	for _, reihenfolge := range [][]func(*DB){modelle, umgekehrt} {
		err := deklariert(reihenfolge...)
		for _, teil := range teile {
			if err == nil || !strings.Contains(err.Error(), teil) {
				t.Fatalf("Meldung %v, erwartet Ablehnung mit %q", err, teil)
			}
		}
	}
}

func TestVergebeneTabellennamenWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	type OrmppTenants struct {
		ID ID `orm:"pk"`
	}
	type PgClass struct {
		ID ID `orm:"pk"`
	}
	type SqliteStand struct {
		ID ID `orm:"pk"`
	}
	type OrderOrmppneu struct {
		ID ID `orm:"pk"`
	}
	type OrderOrmppweg struct {
		ID ID `orm:"pk"`
	}
	type OrderVorgeo struct {
		ID ID `orm:"pk"`
	}
	type OrderVorglobal struct {
		ID ID `orm:"pk"`
	}
	type AuftragSnapshotsOrmppneu struct {
		ID ID `orm:"pk"`
	}
	for tabelle, modell := range map[string]func(*DB){
		"ormpp_tenants":              crudModell[OrmppTenants](),
		"pg_class":                   crudModell[PgClass](),
		"sqlite_stand":               crudModell[SqliteStand](),
		"order_ormppneu":             crudModell[OrderOrmppneu](),
		"order_ormppweg":             crudModell[OrderOrmppweg](),
		"order_vorgeo":               crudModell[OrderVorgeo](),
		"order_vorglobal":            crudModell[OrderVorglobal](),
		"auftrag_snapshots_ormppneu": crudModell[AuftragSnapshotsOrmppneu](),
	} {
		t.Run(tabelle, func(t *testing.T) {
			t.Parallel()
			ablehnung(t, []func(*DB){modell}, tabelle, "umbenennen")
		})
	}
}

func TestSystemspaltenWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	type MitXmin struct {
		ID   ID `orm:"pk"`
		Xmin int64
	}
	type MitXmax struct {
		ID   ID `orm:"pk"`
		Xmax int64
	}
	type MitCmin struct {
		ID   ID `orm:"pk"`
		Cmin int64
	}
	type MitCmax struct {
		ID   ID `orm:"pk"`
		Cmax int64
	}
	type MitCtid struct {
		ID   ID `orm:"pk"`
		Ctid string
	}
	type MitTableoid struct {
		ID       ID `orm:"pk"`
		Tableoid int64
	}
	type MitYbctid struct {
		ID     ID `orm:"pk"`
		Ybctid []byte
	}
	for spalte, modell := range map[string]func(*DB){
		"xmin": crudModell[MitXmin](), "xmax": crudModell[MitXmax](),
		"cmin": crudModell[MitCmin](), "cmax": crudModell[MitCmax](),
		"ctid": crudModell[MitCtid](), "tableoid": crudModell[MitTableoid](),
		"ybctid": crudModell[MitYbctid](),
	} {
		t.Run(spalte, func(t *testing.T) {
			t.Parallel()
			ablehnung(t, []func(*DB){modell}, `"`+spalte+`"`, "umbenennen")
		})
	}
}

func TestFelderAufDerselbenSpalteWerdenAbgelehnt(t *testing.T) {
	t.Parallel()
	type GleicheAbkuerzung struct {
		ID     ID `orm:"pk"`
		UserID string
		UserId string
	}
	type GleicherUnterstrich struct {
		ID        ID `orm:"pk"`
		User_Name string
		UserName  string
	}
	// Beide Namen stimmen in den ersten 63 Byte überein.
	type ErstGekuerztGleich struct {
		ID                                                                  ID `orm:"pk"`
		AaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaEins string
		AaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaZwei string
	}
	// Die Suchspalte des ersten Feldes kürzt PostgreSQL auf den Namen des zweiten.
	type SuchspalteGekuerzt struct {
		ID                                                              ID     `orm:"pk"`
		Aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa       string `orm:"encrypted,lookup"`
		Aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_looku string
	}
	for name, fall := range map[string]struct {
		modell func(*DB)
		teile  []string
	}{
		"UserID und UserId":      {crudModell[GleicheAbkuerzung](), []string{"UserID", "UserId", "Spalte"}},
		"User_Name und UserName": {crudModell[GleicherUnterstrich](), []string{"User_Name", "UserName", "Spalte"}},
		"erst gekürzt gleich":    {crudModell[ErstGekuerztGleich](), []string{"Eins", "Zwei", "Spalte"}},
		"Suchspalte gekürzt":     {crudModell[SuchspalteGekuerzt](), []string{"_looku", "Suchspalte"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ablehnung(t, []func(*DB){fall.modell}, fall.teile...)
		})
	}
}

// Tabellen, Indizes und Primärschlüssel teilen sich einen Namensraum.
func TestTabelleNebenIndexOderSchluesselWirdAbgelehnt(t *testing.T) {
	t.Parallel()
	type Order struct {
		ID    ID     `orm:"pk"`
		Nr    string `orm:"unique"`
		Text  string `orm:"index"`
		Suche string `orm:"prefix"`
	}
	type OrderPkey struct {
		ID ID `orm:"pk"`
	}
	type IxOrderText struct {
		ID ID `orm:"pk"`
	}
	type UxOrderNr struct {
		ID ID `orm:"pk"`
	}
	type PxOrderSuche struct {
		ID ID `orm:"pk"`
	}
	type OrderGeoEuPkey struct {
		ID ID `orm:"pk"`
	}
	type UxTicketEventsGeoSeq struct {
		ID ID `orm:"pk"`
	}
	type IxTicketEventsArchiveGeoSeq struct {
		ID ID `orm:"pk"`
	}
	type TicketPkey struct {
		ID ID `orm:"pk"`
	}
	type TicketEventsPkey struct {
		ID ID `orm:"pk"`
	}
	type TicketEventsArchivePkey struct {
		ID ID `orm:"pk"`
	}
	type TicketSnapshotsPkey struct {
		ID ID `orm:"pk"`
	}
	type TicketEventsGeoDefault struct {
		ID ID `orm:"pk"`
	}
	type TicketEventsGeoDefaultPkey struct {
		ID ID `orm:"pk"`
	}
	type TicketEventsGeoEu struct {
		ID ID `orm:"pk"`
	}
	// 61 Zeichen: der Primärschlüsselname kürzt die Tabelle auf 58.
	type AaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaBcd struct {
		ID ID `orm:"pk"`
	}
	type AaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaPkey struct {
		ID ID `orm:"pk"`
	}
	order, ticket := crudModell[Order](), ticketMitOptionen()
	for tabelle, fall := range map[string]struct {
		modelle []func(*DB)
		partner string
	}{
		"order_pkey":                       {[]func(*DB){order, crudModell[OrderPkey]()}, "Order"},
		"ix_order_text":                    {[]func(*DB){order, crudModell[IxOrderText]()}, "Order"},
		"ux_order_nr":                      {[]func(*DB){order, crudModell[UxOrderNr]()}, "Order"},
		"px_order_suche":                   {[]func(*DB){order, crudModell[PxOrderSuche]()}, "Order"},
		"order_geo_eu_pkey":                {[]func(*DB){order, crudModell[OrderGeoEuPkey](), mitRegionen}, "Order"},
		"ux_ticket_events_geo_seq":         {[]func(*DB){ticket, crudModell[UxTicketEventsGeoSeq]()}, "Ticket"},
		"ix_ticket_events_archive_geo_seq": {[]func(*DB){ticket, crudModell[IxTicketEventsArchiveGeoSeq]()}, "Ticket"},
		"ticket_pkey":                      {[]func(*DB){ticket, crudModell[TicketPkey]()}, "Ticket"},
		"ticket_events_pkey":               {[]func(*DB){ticket, crudModell[TicketEventsPkey]()}, "Ticket"},
		"ticket_events_archive_pkey":       {[]func(*DB){ticket, crudModell[TicketEventsArchivePkey]()}, "Ticket"},
		"ticket_snapshots_pkey":            {[]func(*DB){ticket, crudModell[TicketSnapshotsPkey]()}, "Ticket"},
		"ticket_events_geo_default":        {[]func(*DB){ticket, crudModell[TicketEventsGeoDefault]()}, "Ticket"},
		"ticket_events_geo_default_pkey":   {[]func(*DB){ticket, crudModell[TicketEventsGeoDefaultPkey]()}, "Ticket"},
		"ticket_events_geo_eu": {[]func(*DB){ticketMitOptionen(GeoGlobal()), crudModell[TicketEventsGeoEu](), mitRegionen},
			"Ticket"},
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_pkey": {[]func(*DB){
			crudModell[AaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaBcd](),
			crudModell[AaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaPkey]()}, "Bcd"},
	} {
		t.Run(tabelle, func(t *testing.T) {
			t.Parallel()
			ablehnung(t, fall.modelle, tabelle, fall.partner, "umbenennen")
		})
	}
}

func TestNamenNebenDenVergebenenBleibenErlaubt(t *testing.T) {
	t.Parallel()
	type Vorgeo struct {
		ID ID `orm:"pk"`
	}
	type Ormpp struct {
		ID ID `orm:"pk"`
	}
	type Pgroup struct {
		ID ID `orm:"pk"`
	}
	type Nachbarn struct {
		ID      ID `orm:"pk"`
		XMin    int64
		Oid     int64
		Ybrowid int64
	}
	// Gleich benannte Indizes zweier Modelle weichen einander aus.
	type User struct {
		ID       ID     `orm:"pk"`
		RoleName string `orm:"index"`
	}
	type UserRole struct {
		ID   ID     `orm:"pk"`
		Name string `orm:"index"`
	}
	err := deklariert(crudModell[Vorgeo](), crudModell[Ormpp](), crudModell[Pgroup](),
		crudModell[Nachbarn](), crudModell[User](), crudModell[UserRole](), ticketMitOptionen(), mitRegionen)
	mussOk(t, err)
}

func TestMigrateLehntVergebeneNamenVorJederAenderungAb(t *testing.T) {
	t.Parallel()
	type OrderVorgeo struct {
		ID ID `orm:"pk"`
	}
	db, err := startDB(t, newTestStore(t), crudModell[OrderVorgeo]())
	if err == nil || !strings.Contains(err.Error(), "order_vorgeo") {
		t.Fatalf("Migrate: %v, erwartet Ablehnung", err)
	}
	spalten, err := db.dial.tableColumns(db.q(), "ormpp_tenants")
	mussOk(t, err)
	if len(spalten) != 0 {
		t.Fatal("Migrate hat vor der Ablehnung Tabellen angelegt")
	}
}
