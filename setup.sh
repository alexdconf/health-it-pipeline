#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO_ROOT"

SYNTHEA_VERSION="v4.0.0"
SYNTHEA_URL="https://github.com/synthetichealth/synthea/releases/download/${SYNTHEA_VERSION}/synthea-with-dependencies.jar"
SYNTHEA_SHA256="ed43c20ad40ba5c3bc724503a5af032715fe3c491620b766148e7c2361e6ecc1"

WHITERABBIT_VERSION="v1.0.0"
WHITERABBIT_URL="https://github.com/OHDSI/WhiteRabbit/releases/download/${WHITERABBIT_VERSION}/WhiteRabbit_${WHITERABBIT_VERSION}.zip"
WHITERABBIT_SHA256="df4af3fb54474526a14727cc0dbb4b50eb98db6b47d976ebe973898f9bcccc2d"

TOOLS_DIR="${REPO_ROOT}/tools"
SYNTHEA_JAR="${TOOLS_DIR}/synthea-with-dependencies.jar"
WHITERABBIT_DIR="${TOOLS_DIR}/WhiteRabbit"

verify_sha256() {
  local file="$1"
  local expected="$2"
  local actual
  if command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "$file" | awk '{print $1}')"
  elif command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$file" | awk '{print $1}')"
  else
    echo "Error: Neither shasum nor sha256sum found; cannot verify checksum for $file." >&2
    exit 1
  fi
  if [[ "$actual" != "$expected" ]]; then
    echo "Error: SHA-256 mismatch for $file" >&2
    echo "  Expected: $expected" >&2
    echo "  Actual:   $actual" >&2
    exit 1
  fi
}

echo "=== 1. Checking Java 17 Runtime ==="
if ! command -v java >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: Java is not installed or not on PATH.
Install Eclipse Temurin Java 17 LTS via SDKMAN:
  curl -s "https://get.sdkman.io" | bash
  source "$HOME/.sdkman/bin/sdkman-init.sh"
  sdk install java 17.0.21-tem
  sdk use java 17.0.21-tem
EOF
  exit 1
fi

JAVA_VERSION_LINE="$(java -version 2>&1 | head -n 1)"
JAVA_MAJOR="$(echo "$JAVA_VERSION_LINE" | sed -E 's/.*"([0-9]+).*/\1/')"
if [[ "$JAVA_MAJOR" != "17" ]]; then
  cat >&2 <<EOF
Error: Expected Java major version 17, but found: ${JAVA_VERSION_LINE}
Switch to Eclipse Temurin Java 17 LTS via SDKMAN:
  sdk install java 17.0.21-tem
  sdk use java 17.0.21-tem
EOF
  exit 1
fi
echo "OK: ${JAVA_VERSION_LINE}"

echo "=== 2. Checking Python & uv ==="
if ! command -v uv >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: uv is not installed or not on PATH.
Install uv (macOS/Linux):
  brew install uv
  # or: curl -LsSf https://astral.sh/uv/install.sh | sh
EOF
  exit 1
fi
echo "OK: $(uv --version)"

EXPECTED_PY="$(tr -d '[:space:]' < "${REPO_ROOT}/.python-version")"
echo "Syncing Python virtual environment (expected Python ${EXPECTED_PY})..."
uv sync
ACTUAL_PY="$(uv run python --version 2>&1)"
if [[ "$ACTUAL_PY" != *"Python ${EXPECTED_PY}"* ]]; then
  echo "Error: Expected Python ${EXPECTED_PY}.x from .python-version, got: ${ACTUAL_PY}" >&2
  exit 1
fi
echo "OK: ${ACTUAL_PY}"

echo "=== 3. Checking Java Tools in tools/ ==="
mkdir -p "$TOOLS_DIR"

if [[ ! -f "$SYNTHEA_JAR" ]]; then
  echo "Downloading Synthea ${SYNTHEA_VERSION}..."
  curl -fSL -o "${SYNTHEA_JAR}.tmp" "$SYNTHEA_URL"
  verify_sha256 "${SYNTHEA_JAR}.tmp" "$SYNTHEA_SHA256"
  mv "${SYNTHEA_JAR}.tmp" "$SYNTHEA_JAR"
else
  verify_sha256 "$SYNTHEA_JAR" "$SYNTHEA_SHA256"
fi
echo "OK: ${SYNTHEA_JAR}"

if [[ ! -x "${WHITERABBIT_DIR}/bin/whiteRabbit" || ! -x "${WHITERABBIT_DIR}/bin/rabbitInAHat" ]]; then
  echo "Downloading OHDSI WhiteRabbit ${WHITERABBIT_VERSION}..."
  TMP_ZIP="$(mktemp "${TMPDIR:-/tmp}/WhiteRabbit.XXXXXX.zip")"
  TMP_EXTRACT="$(mktemp -d "${TMPDIR:-/tmp}/WhiteRabbit.XXXXXX")"
  trap 'rm -rf "$TMP_ZIP" "$TMP_EXTRACT"' EXIT

  curl -fSL -o "$TMP_ZIP" "$WHITERABBIT_URL"
  verify_sha256 "$TMP_ZIP" "$WHITERABBIT_SHA256"
  unzip -q "$TMP_ZIP" -d "$TMP_EXTRACT"

  rm -rf "$WHITERABBIT_DIR"
  if [[ -d "${TMP_EXTRACT}/WhiteRabbit_${WHITERABBIT_VERSION}" ]]; then
    mv "${TMP_EXTRACT}/WhiteRabbit_${WHITERABBIT_VERSION}" "$WHITERABBIT_DIR"
  elif [[ -d "${TMP_EXTRACT}/WhiteRabbit" ]]; then
    mv "${TMP_EXTRACT}/WhiteRabbit" "$WHITERABBIT_DIR"
  elif [[ -d "${TMP_EXTRACT}/bin" ]]; then
    mkdir -p "$WHITERABBIT_DIR"
    mv "${TMP_EXTRACT}"/* "$WHITERABBIT_DIR/"
  else
    # Single top-level directory fallback
    TOP_DIR="$(find "$TMP_EXTRACT" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
    if [[ -n "$TOP_DIR" && -d "${TOP_DIR}/bin" ]]; then
      mv "$TOP_DIR" "$WHITERABBIT_DIR"
    else
      echo "Error: Unexpected WhiteRabbit archive structure." >&2
      exit 1
    fi
  fi
  chmod +x "${WHITERABBIT_DIR}/bin/whiteRabbit" "${WHITERABBIT_DIR}/bin/rabbitInAHat"
fi
echo "OK: ${WHITERABBIT_DIR}/bin/whiteRabbit & rabbitInAHat"

echo "=== 4. Checking Phase 2 Infrastructure & Container Tools ==="
if ! command -v docker >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: docker is not installed or not on PATH.
Install Docker Desktop (macOS):
  brew install --cask docker
EOF
  exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: 'docker compose' plugin is not available.
Install or update Docker Desktop (macOS) so Compose v2 is enabled:
  brew install --cask docker
EOF
  exit 1
fi
echo "OK: $(docker --version)"
echo "OK: $(docker compose version)"

if ! command -v terraform >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: terraform is not installed or not on PATH.
Install Terraform (macOS/Homebrew):
  brew tap hashicorp/tap
  brew install hashicorp/tap/terraform
EOF
  exit 1
fi
echo "OK: $(terraform version | head -n 1)"

if ! command -v tflint >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: tflint is not installed or not on PATH.
Install TFLint (macOS/Homebrew):
  brew install tflint
EOF
  exit 1
fi
echo "OK: $(tflint --version | head -n 1)"

if command -v checkov >/dev/null 2>&1; then
  echo "OK: checkov $(checkov --version 2>&1 | head -n 1) (system)"
elif uv run --no-sync checkov --version >/dev/null 2>&1; then
  echo "OK: checkov $(uv run --no-sync checkov --version 2>&1 | head -n 1) (uv)"
elif command -v uvx >/dev/null 2>&1; then
  echo "OK: checkov (via uvx fallback)"
else
  cat >&2 <<'EOF'
Error: checkov is not installed and uvx is not available.
Install Checkov (macOS/Homebrew or uv):
  brew install checkov
  # or: uv tool install checkov
EOF
  exit 1
fi

if ! command -v lstk >/dev/null 2>&1; then
  cat >&2 <<'EOF'
Error: lstk (LocalStack CLI) is not installed or not on PATH.
Install LocalStack CLI:
  npm install -g @localstack/lstk
  # or: brew install localstack/tap/lstk
EOF
  exit 1
fi
echo "OK: $(lstk --version | head -n 1)"

echo "=== Preflight Complete ==="
