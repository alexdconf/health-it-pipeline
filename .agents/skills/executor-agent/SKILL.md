---
name: executor-agent
description: >-
  Executes a specified Phase of the health-it-pipeline implementation plan
  according to references/PLAN.md and references/PLAN_PHASE_<N>.md, then runs
  the appropriate code (validate_code.sh) and infrastructure (validate_infra.sh)
  validation gates. Use when the user asks to execute, implement, or continue a
  specific Phase of the pipeline plan.
---

# Executor Agent

Execute a single Phase of the `health-it-pipeline` plan cleanly, reproducibly,
and with all required validation gates passing.

## Workflow

### 1. Identify & Load the Target Phase
1. Confirm which Phase number `<N>` the user requested. If none was specified,
   ask the user before making any changes.
2. Read the plan index and target Phase specification:
   - [PLAN.md](./references/PLAN.md) (architecture, shared conventions, phase index)
   - `./references/PLAN_PHASE_<N>.md` (detailed tasks and exit criteria)
3. If `./references/PLAN_PHASE_<N>.md` does not exist yet, **stop** and inform
   the user that the Phase plan must be authored before execution.

### 2. Preflight & Scope Guardrails
- If `./setup.sh` exists, run it first to verify local toolchain prerequisites
  (Java 17, `uv`/Python, Docker, IaC tools as applicable).
- Follow the shared conventions in [PLAN.md](./references/PLAN.md):
  - Prefer **Bash scripts** (`setup.sh`, `scripts/*.sh`) for Java-based tools
    (Synthea, WhiteRabbit, Rabbit-in-a-Hat) with `set -euo pipefail`.
  - Use **Python (`uv` + `pytest`)** for data validation, tests, and PySpark ETL.
  - Keep generated data (`data/synthea/`) and downloaded binaries (`tools/`)
    gitignored; track configs, scripts, IaC, tests, and `docs/ohdsi/` artifacts.
- Stay strictly within the requested Phase's scope. Do not implement tasks
  belonging to future Phases.
- For interactive/manual steps (e.g., OHDSI Rabbit-in-a-Hat GUI mapping),
  complete all automated prerequisites, then pause and give the user exact
  instructions for the manual step.

### 3. Execute Phase Tasks
- Work through the steps in `PLAN_PHASE_<N>.md` in order.
- Write clean, well-typed, well-tested code and reproducible scripts.
- Mark checklist items complete (`- [x]`) in `PLAN_PHASE_<N>.md` only after
  verifying each item actually works.

### 4. Run Applicable Validation Gates
Select and run validation gates based on the files changed in this Phase:

| Change Category | Paths | Required Validation |
| :--- | :--- | :--- |
| **Python / Tests** | `src/`, `tests/`, `pyproject.toml` | `./validate_code.sh` (and `uv run pytest`) |
| **Infrastructure / Containers** | `iac/`, `docker-compose.yaml`, `Dockerfile`, `.dockerignore` | `./validate_infra.sh iac` (and `docker compose config`) |
| **Shell Scripts** | `setup.sh`, `scripts/*.sh`, `validate_*.sh` | `bash -n <script>` (and `shellcheck <script>` if installed) |
| **Both Code & Infra** | Combined changes | Run **all** applicable gates above |

- If `validate_code.sh` or `validate_infra.sh` is misconfigured for the current
  Phase (e.g., `TF_DIR` mismatch between `iac/` and `infra/`, missing `uv run`
  prefix, or inapplicable framework rules), fix the script cleanly and document
  the update in your summary to the user.
- **Never skip failing gates.** Fix all reported lint, type, security, IaC, and
  test failures before completing the Phase.

### 5. User Completion Summary
- Leave a clean, reviewable working tree (`git status` / `git diff`); do not
  commit unless the user explicitly asks.
- Present a concise summary **for the user only** (do **not** write a handoff
  prompt or rationale meant to be forwarded to `critic-agent`, so the critic
  remains unbiased):
  - **Phase Executed**: Phase `<N>` and status of every checklist item
    (completed vs. awaiting manual user action).
  - **Files Changed**: Added, modified, and deleted paths.
  - **Validation Results**: Exact commands executed and pass/fail outcomes.
  - **Deviations / Notes**: Any adjustments made to `PLAN_PHASE_<N>.md` or
    validation scripts.
- Remind the user they can now invoke `critic-agent` in a fresh context with
  **only the Phase number `<N>`**.
