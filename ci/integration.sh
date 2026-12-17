#!/usr/bin/env bash
# Depuis la racine du dépôt, sur un hôte où les ports de GEOREF sont libres.
set -euo pipefail

project="georef-ci-$(openssl rand -hex 8)"
export PGPASSWORD
PGPASSWORD="$(openssl rand -hex 24)"
compose=(docker compose --env-file /dev/null -p "$project" -f compose.yaml -f monitoring/compose.yaml)

cleanup() {
  result=$?
  if (( result != 0 )); then
    "${compose[@]}" ps -a || true
    "${compose[@]}" logs --tail 35 kafka kafka-exporter prometheus grafana || true
  fi
  # Ces volumes appartiennent exclusivement au projet temporaire créé ci-dessus.
  "${compose[@]}" down -v --timeout 15
  exit "$result"
}
"${compose[@]}" config --quiet
trap cleanup EXIT
"${compose[@]}" up -d --wait --wait-timeout 240
"${compose[@]}" exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
"${compose[@]}" run --rm --no-deps -v ./monitoring/rules.test.yml:/tmp/rules.test.yml:ro \
  --entrypoint /bin/promtool prometheus test rules /tmp/rules.test.yml

export GEOREF_INTEGRATION=1 GEOREF_MONITORING=1
# Un seul consommateur de test par groupe. Les cas s'exécutent séquentiellement.
selection="integration and not browser"
if [[ "${GEOREF_BROWSER:-0}" == 1 ]]; then
  selection="integration"
fi
python -m pytest -q -s -m "$selection" --junitxml=reports/integration.xml
