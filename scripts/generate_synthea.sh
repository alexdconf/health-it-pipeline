#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

POPULATION="${1:-1000}"
SEED="${2:-42}"
STATE="${3:-Massachusetts}"

SYNTHEA_JAR="${REPO_ROOT}/tools/synthea-with-dependencies.jar"
SYNTHEA_CONFIG="${REPO_ROOT}/config/synthea/synthea.properties"

if [[ ! -f "$SYNTHEA_JAR" ]]; then
  echo "Error: Synthea JAR not found at $SYNTHEA_JAR. Run ./setup.sh first." >&2
  exit 1
fi

if [[ ! -f "$SYNTHEA_CONFIG" ]]; then
  echo "Error: Synthea config not found at $SYNTHEA_CONFIG." >&2
  exit 1
fi

# Clean prior output so repeated runs with the same seed are deterministic
rm -rf "${REPO_ROOT}/data/synthea/fhir" "${REPO_ROOT}/data/synthea/csv" "${REPO_ROOT}/data/synthea/metadata"
mkdir -p "${REPO_ROOT}/data/synthea"

echo "Generating Synthea cohort: population=${POPULATION}, seed=${SEED}, state=${STATE}"
java -jar "$SYNTHEA_JAR" \
  -s "$SEED" \
  -p "$POPULATION" \
  -c "$SYNTHEA_CONFIG" \
  "$STATE"

echo "Synthea export complete:"
echo "  FHIR R4 NDJSON: ${REPO_ROOT}/data/synthea/fhir"
echo "  Native CSVs:    ${REPO_ROOT}/data/synthea/csv"
