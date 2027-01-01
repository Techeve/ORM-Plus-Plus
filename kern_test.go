package orm

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// kernYugabyte ist die Auswahl für den kurzen Lauf gegen YugabyteDB
// (scripts/yugabyte-test.sh): Abläufe, bei denen sich YugabyteDB anders
// verhält als PostgreSQL. Alles Übrige prüft PostgreSQL.
var kernYugabyte = strings.Fields(`
	GeoGlobalUmbauBestehenderTabelle GeoGlobalUmbauBrichtBeiDublettenAbUndSetztFort
	GeoGlobalUngueltigerIndexWirdNeuAngelegt GeoUmbauSetztNachAbbruchFort
	GeoPartitionenWerdenNachgezogen BestandsUmbau
	UmbauBleibtFuerSchreiberVollstaendig UmbauAbbruchLaesstDenAltenStandInBetrieb
	ZweiteInstanzWartetAufDenUmbau UmbauNimmtDenNachlaufMit
	AbgebrochenerTauschWirdZuEndeGefuehrt UmbauKommtUnterLesendenSchreibernAnsEnde
	ExportWaehrendDesUmbaus UebernahmeLaesstSchreibzugriffeWarten
	UebernahmeAbbruchLaesstDieZeilenStehen LiegengebliebenePartitionKommtZurueck

	MigrateLockertVorhandeneSpalten MigrateLockertAuchFertigeVersion
	AbgebrochenesLockernWirdFortgesetzt MigrateLockertPartitionierteTabellen
	AlterColumnHasSingleDefault PlacementSchliesstColocationAus
	AlterAddedEncryptedColumnReadsAsZero AlterAddedJSONColumnReadsAsZero
	MigrationExpandContractTwoInstances BatchScriptCheckpointResume
	MigrationWiederaufnahme GleichzeitigeDDLIstSichtbar MehrereInstanzenGleichzeitig
	WartetAufDenKatalogDesKnotens TypwechselDerSpalteImBetrieb
	AbbruchDurchIndexUmbauIstWiederholbar KatalogLesenBeginntNachAbbruchVonVorn

	IndexFrischPasst IndexAbgleichErsetztAlteForm IndexAbgleichLegtFehlendeAn
	IndexAbgleichSetztFort IndexAbgleichHaeltEindeutigkeit IndexAbgleichZweiInstanzen
	IndexAbgleichAppend IndexAbgleichLangeNamen IndexNachtraeglich
	IndexSollFolgtDerAblage IndexUeberZuLangemBestand PrefixNutztIndex
	PrefixIndexNachUmbau NeueRegelMitDublettenHaeltDasUpgradeAn
	DublettenBeimIndexbauSindEinKonflikt IndexMitGleichenLeerwertenWirdErsetzt

	AppendGleichzeitigLueckenlos AppendKonfliktTrifftNurEinen
	AppendWarteschlangeTeiltAuf AppendGemeinsamMeldetNurDenVergebenenWert
	AppendGemeinsamMeldetGeloeschtesZiel AppendHaeltDasLoeschenDesZielsAuf
	AppendPrueftDasLogUnterDerSperre AppendInTxNimmtNurSichSelbstZurueck
	AppendWartetAufSeinZielAllein AppendWartetAufSeineZeileAllein
	AppendInTxSperrtDieRegionNichtBeimWarten AppendUndUmgebendeTx
	KonflikteNachIndextauschInPartition VersionskonfliktBeiLangemTabellennamen

	TxWiederholtBeiSerialisierungsfehler TxGibtNachZehnVersuchenAuf
	AbfrageWiederholtBeiKonflikt EinzelneAnweisungWiederholtBeiKonflikt
	TxEchterSchreibkonflikt ProbeAufAdvisorySperren ProbeWartetNichtAufDieSperre
	QueryDeletePrueftDenFilterNachDerSperre NeuerVerweisHaeltDasLoeschenAuf
	VerweisWartetAufDasLoeschen KaskadeWartetAufNeueVerweise
	EindeutigkeitBeiGleichzeitigemSchreibenUeberRegionen
	PrimaerschluesselAusserhalbDerHeimatEindeutig

	TenantExport TenantPurge ImportRoundTrip ImportAbbruch ImportGeoGegenwart
	ImportNurEinerJeTenant AbgebrochenerImportRaeumtEreignisseWeg
	GleichzeitigeImporteTeilenKeineEreignisID ImportGleicheAggregatIDGleichzeitig
	ReaktorWartetAufImport

	CRUDGeoPartitioniert MoveTenant RemoveRegion UpsertNachUmzug
	UmzugVerliertKeineEreignisse UmzugWartetAufZeileAmZiel
	UmzugNebenWorkernUndAppends UmzugPrueftBelegteSchluesselVorDerErstenAenderung
	SperreInFremderRegionHaeltHeimatNichtAuf LesenFasstNurDiePartitionDerHeimatAn

	TriggerBleibenBeimNeustartStehen TriggerWerdenNachgefuehrt
	NachlaufGenauEineInstanz NachlaufGleicheIDInZweiRegionen NachlaufRegionswechsel
	NachgetragenerVerweisHaeltDasLoeschenAuf
	UmbauPartitionierterTabellenMitVerwaistenZeilen
	HoldLease Reaktor AusfallEinerRegionHaeltNachbarnNichtAuf
	HaengendeRegionHatEigeneFrist
`)

// nurKern überspringt auf Wunsch alles außerhalb der Auswahl.
func nurKern(t testing.TB) {
	t.Helper()
	name, _, _ := strings.Cut(t.Name(), "/")
	if os.Getenv("ORMPP_TEST_UMFANG") == "kern" && !slices.Contains(kernYugabyte, strings.TrimPrefix(name, "Test")) {
		t.Skip("gehört nicht zur Kernauswahl")
	}
}

// Ein umbenannter Test darf nicht still aus der Auswahl fallen.
func TestKernauswahlNenntVorhandeneTests(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	mussOk(t, err)
	vorhanden := map[string]bool{}
	for _, f := range files {
		src, err := os.ReadFile(f)
		mussOk(t, err)
		for _, m := range regexp.MustCompile(`(?m)^func Test(\w+)\(`).FindAllSubmatch(src, -1) {
			vorhanden[string(m[1])] = true
		}
	}
	gesehen := map[string]bool{}
	for _, name := range kernYugabyte {
		if !vorhanden[name] || gesehen[name] {
			t.Errorf("Test%s fehlt oder steht doppelt in der Auswahl", name)
		}
		gesehen[name] = true
	}
}
