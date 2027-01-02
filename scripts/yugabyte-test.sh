#!/bin/bash
# Verhaltenssuite gegen YugabyteDB, in eigenen Containern, die am Ende wieder
# verschwinden. Ohne Schalter läuft die Kernauswahl (kern_test.go),
# mit --voll die ganze Suite.
#
#   scripts/yugabyte-test.sh [--voll] [--ssh <ziel>] [--container <n>] [--muster <regex>] [--version <tag>]
#
# --ssh führt Docker auf einem anderen Linux-Rechner aus (dort: sudo ohne
# Passwort). Wann welcher Lauf fällig ist: AGENTS.md, Abschnitt Tests.
set -euo pipefail

umfang=kern ziel='' anzahl=4 muster='^Test' version=2025.2.9.1-b3
while [ $# -gt 0 ]; do
  case $1 in
    --voll) umfang=voll; shift ;;
    --ssh) ziel=$2; shift 2 ;;
    --container) anzahl=$2; shift 2 ;;
    --muster) muster=$2; shift 2 ;;
    --version) version=$2; shift 2 ;;
    *) sed -n '2,10s/^# \{0,1\}//p' "$0"; exit 2 ;;
  esac
done

cd "$(dirname "$0")/.."
lauf=ormpp-yb-$$
arbeit=$(mktemp -d)
mkdir "$arbeit/offen" "$arbeit/log"

dock() {
  if [ -z "$ziel" ]; then docker "$@"; return; fi
  ssh -o ServerAliveInterval=30 "$ziel" "sudo -n docker $(printf '%q ' "$@")"
}

aufraeumen() {
  for i in $(seq "$anzahl"); do dock rm -f -v "$lauf-$i" >/dev/null 2>&1 </dev/null || true; done
}
trap aufraeumen EXIT
trap 'exit 130' INT TERM HUP

# Die Testdatei läuft im Container der Datenbank: So braucht es weder offene
# Ports noch Dateien auf dem Rechner. Einige Tests lesen Vorlagen und
# Testquellen, deshalb kommen sie mit.
starte() {
  dock run -d --name "$lauf-$1" --hostname yb --memory 10g "yugabytedb/yugabyte:$version" \
    bin/yugabyted start --background=false >/dev/null </dev/null
  # Ohne --no-xattrs schickt macOS Attribute mit, die Docker ablehnt.
  tar --no-xattrs -cf - -C "$arbeit" orm.test -C "$PWD" testdata ./*_test.go | dock cp - "$lauf-$1:/tmp/"
}

# Ein Container trägt nur einen Test zur Zeit: Gleichzeitige Schemaänderungen
# führen auf einem Einzelknoten zu Katalogfehlern, und er hat eine Obergrenze
# für Tablets.
arbeite() {
  local paket name
  for paket in "$arbeit"/offen/*; do
    name=$(basename "$paket")
    mv "$paket" "$arbeit/log/$name.tests" 2>/dev/null || continue
    dock exec -w /tmp -e ORMPP_TEST_BACKEND=yugabyte \
      -e ORMPP_TEST_DSN=postgres://yugabyte@yb:5433/yugabyte "$lauf-$1" \
      ./orm.test -test.v -test.parallel 1 -test.timeout 25m \
      -test.run "^($(paste -sd'|' "$arbeit/log/$name.tests"))\$" \
      >"$arbeit/log/$name.log" 2>&1 </dev/null || echo "Paket $name: nicht bestanden"
  done
}

echo "Übersetze die Tests"
GOWORK=off GOOS=linux GOARCH=${GOARCH:-amd64} CGO_ENABLED=0 go test -vet=off -c -o "$arbeit/orm.test" .
echo "Starte $anzahl Container mit YugabyteDB $version"
for i in $(seq "$anzahl"); do starte "$i"; done

if [ "$umfang" = kern ]; then
  sed -n '/^var kernYugabyte/,/^.)/p' kern_test.go | grep -oE '\b[A-Z][A-Za-z0-9]+\b' | grep -v '^Fields$' |
    sed 's/^/Test/' | grep -E "$muster" >"$arbeit/alle"
else
  dock exec "$lauf-1" /tmp/orm.test -test.list "$muster" </dev/null | grep '^Test' >"$arbeit/alle"
fi
# Kleine Pakete: Ein langsames am Ende hält dann nur kurz auf.
split -l 4 -a 3 "$arbeit/alle" "$arbeit/offen/"
echo "$(wc -l <"$arbeit/alle" | tr -d ' ') Tests, Umfang $umfang, Protokolle in $arbeit/log"
for i in $(seq "$anzahl"); do arbeite "$i" & done
wait

# Gezählt wird gegen die Liste: Bricht ein Paket ab, fehlen seine Tests.
zaehle() { cat "$arbeit"/log/*.log | grep -cE "^--- $1: " || true; }
ok=$(zaehle PASS) rot=$(zaehle FAIL) aus=$(zaehle SKIP)
fehlt=$(($(wc -l <"$arbeit/alle") - ok - rot - aus))
echo "bestanden $ok, nicht bestanden $rot, übersprungen $aus, ohne Ergebnis $fehlt"
grep -hE '^--- FAIL: ' "$arbeit"/log/*.log || true
rm -f "$arbeit/orm.test"
[ "$rot" -eq 0 ] && [ "$fehlt" -eq 0 ] && [ "$ok" -gt 0 ]
