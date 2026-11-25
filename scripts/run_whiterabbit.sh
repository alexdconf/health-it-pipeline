#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

WR_BIN="${REPO_ROOT}/tools/WhiteRabbit/bin/whiteRabbit"
INI_TEMPLATE="${REPO_ROOT}/config/whiterabbit/WhiteRabbit.ini"
CSV_DIR="${REPO_ROOT}/data/synthea/csv"
OUTPUT_DIR="${REPO_ROOT}/docs/ohdsi"
OUTPUT_REPORT="${OUTPUT_DIR}/ScanReport.xlsx"

if [[ ! -x "$WR_BIN" ]]; then
  echo "Error: WhiteRabbit CLI not found or not executable at $WR_BIN. Run ./setup.sh first." >&2
  exit 1
fi

if [[ ! -f "$INI_TEMPLATE" ]]; then
  echo "Error: WhiteRabbit config not found at $INI_TEMPLATE." >&2
  exit 1
fi

if [[ ! -d "$CSV_DIR" ]]; then
  echo "Error: Synthea CSV directory not found at $CSV_DIR. Run ./scripts/generate_synthea.sh first." >&2
  exit 1
fi

TMP_INI="$(mktemp "${TMPDIR:-/tmp}/WhiteRabbit.XXXXXX.ini")"
cleanup() {
  rm -f "$TMP_INI"
}
trap cleanup EXIT

# Resolve WORKING_FOLDER to an absolute path for WhiteRabbit CLI compatibility
awk -v dir="$CSV_DIR" '/^WORKING_FOLDER[[:space:]]*=/ { print "WORKING_FOLDER = " dir; next } { print }' \
  "$INI_TEMPLATE" > "$TMP_INI"

echo "Running OHDSI WhiteRabbit CLI scan against ${CSV_DIR}..."
"$WR_BIN" -ini "$TMP_INI"

GENERATED_REPORT="${CSV_DIR}/ScanReport.xlsx"
if [[ ! -f "$GENERATED_REPORT" ]]; then
  echo "Error: Expected ScanReport.xlsx at ${GENERATED_REPORT}, but it was not created." >&2
  exit 1
fi

mkdir -p "$OUTPUT_DIR"
cp "$GENERATED_REPORT" "$OUTPUT_REPORT"
echo "Saved WhiteRabbit scan report to ${OUTPUT_REPORT}"
