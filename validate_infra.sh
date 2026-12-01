#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO_ROOT"

# Safely load non-secret local overrides from .env (if present) without executing shell code
# and without clobbering already-exported environment variables.
if [[ -f "${REPO_ROOT}/.env" ]]; then
  while IFS= read -r raw_line || [[ -n "$raw_line" ]]; do
    line="${raw_line%$'\r'}"
    [[ -z "$line" || "$line" =~ ^[[:space:]]*# ]] && continue
    if [[ "$line" =~ ^[[:space:]]*([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
      key="${BASH_REMATCH[1]}"
      val="${BASH_REMATCH[2]}"
      val="${val#\"}"
      val="${val%\"}"
      val="${val#\'}"
      val="${val%\'}"
      if [[ -z "${!key+x}" ]]; then
        export "${key}=${val}"
      fi
    fi
  done < "${REPO_ROOT}/.env"
fi

TF_DIR="${1:-iac}"
LOCALSTACK_HEALTH_URL="http://localhost:${LOCALSTACK_PORT:-4566}/_localstack/health"

run_checkov() {
  if command -v checkov >/dev/null 2>&1; then
    checkov "$@"
  elif uv run --no-sync checkov --version >/dev/null 2>&1; then
    uv run --no-sync checkov "$@"
  elif command -v uvx >/dev/null 2>&1; then
    uvx --python 3.12 --from "checkov==3.4.11" checkov "$@"
  else
    echo "Error: checkov is not installed (neither on PATH nor via uv/uvx)." >&2
    exit 1
  fi
}

echo "=== Stage 1: Compose Config, Static Terraform & Security Analysis ==="
echo "--- 1.1 Docker Compose Config Validation ---"
docker compose config -q

echo "--- 1.2 Terraform Format & Validate (${TF_DIR}) ---"
terraform -chdir="$TF_DIR" fmt -check -recursive
terraform -chdir="$TF_DIR" init -backend=false -input=false >/dev/null
terraform -chdir="$TF_DIR" validate

echo "--- 1.3 TFLint (${TF_DIR}) ---"
tflint --chdir="$TF_DIR" --init >/dev/null
tflint --chdir="$TF_DIR" --minimum-failure-severity=error

echo "--- 1.4 Checkov Security Scan (${TF_DIR}) ---"
run_checkov -d "$TF_DIR" --framework terraform --quiet --compact

echo "=== Stage 2: LocalStack Terraform Tests & Container Stack Smoke Tests ==="
echo "--- 2.1 Verify LocalStack Reachability ---"
if ! curl -fsS "$LOCALSTACK_HEALTH_URL" >/dev/null 2>&1; then
  cat >&2 <<EOF
Error: LocalStack is not reachable at ${LOCALSTACK_HEALTH_URL}.
Start the local validation stack first:
  docker compose up -d --wait
EOF
  exit 1
fi

echo "--- 2.2 LocalStack Terraform Integration Tests (lstk tf test) ---"
# Scrub ambient developer AWS credentials so tests never touch a live AWS account.
# Run from inside $TF_DIR so `lstk tf` discovers the initialized provider in .terraform/.
(
  cd "$TF_DIR"
  env \
    -u AWS_ACCESS_KEY_ID \
    -u AWS_SECRET_ACCESS_KEY \
    -u AWS_PROFILE \
    -u AWS_SESSION_TOKEN \
    -u AWS_SHARED_CREDENTIALS_FILE \
    -u AWS_CONFIG_FILE \
    terraform init -input=false >/dev/null

  env \
    -u AWS_ACCESS_KEY_ID \
    -u AWS_SECRET_ACCESS_KEY \
    -u AWS_PROFILE \
    -u AWS_SESSION_TOKEN \
    -u AWS_SHARED_CREDENTIALS_FILE \
    -u AWS_CONFIG_FILE \
    lstk tf test -verbose
)

echo "--- 2.3 Container Stack Smoke Tests (pytest -m infra) ---"
uv run pytest -m infra tests/test_infra_stack.py

echo "=== All Infrastructure Validation Gates Passed ==="
