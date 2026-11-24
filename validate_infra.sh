#!/usr/bin/env bash
set -euo pipefail

TF_DIR="${1:-infra}"

echo "=== Stage 1: Static Terraform & Security Analysis ==="
terraform -chdir="$TF_DIR" fmt -check -recursive
terraform -chdir="$TF_DIR" init -backend=false -input=false >/dev/null
terraform -chdir="$TF_DIR" validate

tflint --chdir="$TF_DIR" --minimum-failure-severity=error
checkov -d "$TF_DIR" --framework terraform --quiet --compact

echo "=== Stage 2: LocalStack Integration Tests via lstk tf ==="
# Runs *.tftest.hcl against LocalStack with automatic endpoint/credential injection
lstk tf -chdir="$TF_DIR" init -input=false
lstk tf -chdir="$TF_DIR" test -verbose

echo "=== All Infrastructure Validation Gates Passed ==="