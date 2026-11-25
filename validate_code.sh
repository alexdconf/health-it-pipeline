#!/usr/bin/env bash
set -euo pipefail

echo "=== 1. Ruff Lint ==="
uv run ruff check .

echo "=== 2. Pyright Type Check ==="
uv run pyright

echo "=== 3. Bandit Security Scan ==="
uv run bandit -r src/ -ll

if command -v semgrep >/dev/null 2>&1; then
  echo "=== 4. Semgrep Static Analysis ==="
  semgrep --config p/python --error src/
else
  echo "=== 4. Semgrep Static Analysis (skipped: semgrep not installed) ==="
fi

echo "=== 5. Dependency Vulnerability Audit ==="
uv run pip-audit

echo "=== 6. Pytest ==="
uv run pytest

echo "=== All Code Validation Gates Passed ==="
