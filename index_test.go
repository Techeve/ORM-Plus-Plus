package orm

import (
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"strings"
	"testing"
)

type IdxZiel struct {
	ID ID `orm:"pk"`
}

type IdxAlles struct {
	ID     ID     `orm:"pk"`
	Suche  string `orm:"index"`
	ZielID ID     `orm:"ref=IdxZiel"`
	AltID  ID     `orm:"ref=IdxZiel,index"`
	Code   string `orm:"unique"`
	Ort    string
	Art    string
}

type IdxLeer struct {
	ID   ID `orm:"pk"`
	Name string
}

type IdxEins struct {
	ID     ID `orm:"pk"`
	ZielID ID `orm:"ref=IdxZiel,unique"`
}

type IdxVorn struct {
	ID     ID `orm:"pk"`
	ZielID ID `orm:"ref=IdxZiel"`
	Name   string
}

type IdxSchluessel struct {
	ID ID `orm:"pk,ref=IdxZiel"`
}

type IdxGeheim struct {
	ID    ID     `orm:"pk"`
	Mail  string `orm:"encrypted,lookup"`
	Login string `orm:"encrypted,lookup,unique"`
}

type IdxLang struct {
	ID                                                             ID     `orm:"pk"`
	EinFeldnameDerLaengerIstAlsEinBezeichnerInPostgresSeinDarfEins string `orm:"index"`
	EinFeldnameDerLaengerIstAlsEinBezeichnerInPostgresSeinDarfZwei string `orm:"index"`
}

// compiled liefert den Model-Plan von T samt Verweisziel, ohne Datenbank.
func compiled[T any](t *testing.T, mode ModelMode, opts ...ModelOption) *model {
	t.Helper()
	var target []ModelOption
	probe := modelOptions{}
	for _, o := range opts {
		o(&probe)
	}
	if probe.tenantFree {
		target = append(target, TenantFree())
	}
	r := newRegistry()
	register(r, reflect.TypeFor[IdxZiel](), CRUD(), target...)
	register(r, reflect.TypeFor[T](), mode, opts...)
	if err := r.resolve(); err != nil {
		t.Fatal(err)
	}
	return r.models[reflect.TypeFor[T]()]
}

// shapes schreibt Indizes als "name(spalte,…)"; ux_ und Eindeutigkeit gehören zusammen.
func shapes(t *testing.T, specs []indexSpec) []string {
	t.Helper()
	var out []string
	for _, s := range specs {
		if s.unique != strings.HasPrefix(s.name, "ux_") {
			t.Errorf("%s: unique = %t", s.name, s.unique)
		}
		out = append(out, s.name+"("+strings.Join(s.cols, ",")+")")
	}
	return out
}

func TestModelIndexes(t *testing.T) {
	t.Parallel()
	sets := []ModelOption{Unique("Ort", "Art"), Index("Art", "Ort")}
	cases := []struct {
		name string
		m    *model
		part bool
		want []string
	}{
		{"alle Deklarationen", compiled[IdxAlles](t, CRUD(), sets...), false, []string{
			"ux_idx_alles_code(tenant_id,code)",
			"ux_idx_alles_ort_art(tenant_id,ort,art)",
			"ix_idx_alles_suche(tenant_id,suche)",
			"ix_idx_alles_ziel_id(ziel_id)",
			"ix_idx_alles_alt_id(alt_id)",
			"ix_idx_alles_art_ort(tenant_id,art,ort)",
		}},
		{"TenantFree", compiled[IdxAlles](t, CRUD(), append(slices.Clone(sets), TenantFree())...), false, []string{
			"ux_idx_alles_code(code)",
			"ux_idx_alles_ort_art(ort,art)",
			"ix_idx_alles_suche(suche)",
			"ix_idx_alles_ziel_id(ziel_id)",
			"ix_idx_alles_alt_id(alt_id)",
			"ix_idx_alles_art_ort(art,ort)",
		}},
		{"partitioniert: geo nur an den eindeutigen", compiled[IdxAlles](t, CRUD(), sets...), true, []string{
			"ux_idx_alles_code(tenant_id,code,geo)",
			"ux_idx_alles_ort_art(tenant_id,ort,art,geo)",
			"ix_idx_alles_suche(tenant_id,suche)",
			"ix_idx_alles_ziel_id(ziel_id)",
			"ix_idx_alles_alt_id(alt_id)",
			"ix_idx_alles_art_ort(tenant_id,art,ort)",
		}},
		{"ohne jeden Index", compiled[IdxLeer](t, CRUD()), false, []string{
			"ix_idx_leer_tenant_id(tenant_id,id)",
		}},
		{"ohne jeden Index, TenantFree", compiled[IdxLeer](t, CRUD(), TenantFree()), false, nil},
		{"ref,unique", compiled[IdxEins](t, CRUD()), false, []string{
			"ux_idx_eins_ziel_id(tenant_id,ziel_id)",
			"ix_idx_eins_ziel_id(ziel_id)",
		}},
		{"ref,unique, TenantFree", compiled[IdxEins](t, CRUD(), TenantFree()), false, []string{
			"ux_idx_eins_ziel_id(ziel_id)",
		}},
		{"orm.Index beginnt mit dem Verweis", compiled[IdxVorn](t, CRUD(), TenantFree(), Index("ZielID", "Name")), false, []string{
			"ix_idx_vorn_ziel_id_name(ziel_id,name)",
		}},
		{"Verweis im Primärschlüssel", compiled[IdxSchluessel](t, CRUD()), false, []string{
			"ix_idx_schluessel_tenant_id(tenant_id,id)",
		}},
		{"lookup", compiled[IdxGeheim](t, CRUD()), false, []string{
			"ux_idx_geheim_login_lookup(tenant_id,login_lookup)",
			"ix_idx_geheim_mail_lookup(tenant_id,mail_lookup)",
		}},
		{"Read-Model ohne eindeutige", compiled[Ticket](t, EventSourced(), ticketEvents()), true, []string{
			"ix_ticket_title(tenant_id,title)",
			"ix_ticket_status(tenant_id,status)",
		}},
	}
	for _, c := range cases {
		if got := shapes(t, modelIndexes(c.m, c.part)); !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got  %v\n want %v", c.name, got, c.want)
		}
	}
}

// PostgreSQL schneidet Namen über 63 Zeichen ab — zwei dürfen dabei nicht
// zu einem werden.
func TestModelIndexesLangeNamen(t *testing.T) {
	t.Parallel()
	m := compiled[IdxLang](t, CRUD(), TenantFree())
	got := modelIndexes(m, false)
	if len(got) != 2 {
		t.Fatalf("Indizes: %v", got)
	}
	first := "ix_idx_lang_" + m.fields[1].column
	second := "ix_idx_lang_" + m.fields[2].column
	sum := sha256.Sum256([]byte(second))
	if want := first[:63]; got[0].name != want {
		t.Errorf("erster Name %q, erwartet %q", got[0].name, want)
	}
	if want := second[:54] + "_" + hex.EncodeToString(sum[:4]); got[1].name != want {
		t.Errorf("zweiter Name %q, erwartet %q", got[1].name, want)
	}
}

func TestEventIndexes(t *testing.T) {
	t.Parallel()
	got := shapes(t, eventIndexes(compiled[Ticket](t, EventSourced(), ticketEvents())))
	want := []string{"ux_ticket_events_geo_seq(geo,seq)", "ix_ticket_events_archive_geo_seq(geo,seq)"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
