#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# Safely load non-secret local overrides from .env (if present) without clobbering exported vars.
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

RUN_ID="${RUN_ID:-latest}"
EXPORT_BUCKET="${HEALTHLAKE_EXPORT_BUCKET:-health-it-pipeline-dev-healthlake-export-000000000000}"
GLUE_ASSETS_BUCKET="${GLUE_ASSETS_BUCKET:-health-it-pipeline-dev-glue-assets-000000000000}"
S3_INPUT_PATH="${S3_INPUT_PATH:-s3a://${EXPORT_BUCKET}/export/${RUN_ID}/}"
S3_VOCAB_PATH="${S3_VOCAB_PATH:-s3a://${GLUE_ASSETS_BUCKET}/vocab/}"

POSTGRES_DB="${POSTGRES_DB:-omop}"
POSTGRES_USER="${POSTGRES_USER:-omop_admin}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-localdev_omop_change_me}"
JDBC_URL="jdbc:postgresql://postgres:5432/${POSTGRES_DB}"

echo "=== Running Glue 5.0 PySpark FHIR -> OMOP CDM v5.4 ETL ==="
echo "  Input: ${S3_INPUT_PATH}"
echo "  Vocab: ${S3_VOCAB_PATH}"
echo "  JDBC:  ${JDBC_URL}"

docker compose exec -T \
  -e PYTHONPATH=/home/hadoop/workspace/src \
  -e PGPASSWORD="${POSTGRES_PASSWORD}" \
  glue spark-submit \
  --master "local[*]" \
  --jars /usr/share/aws/glue-pds/jars/postgresql-42.7.3.jar \
  --conf spark.sql.shuffle.partitions=4 \
  /home/hadoop/workspace/src/health_it_pipeline/etl/fhir_to_omop.py \
  --s3-input-path "${S3_INPUT_PATH}" \
  --s3-vocab-path "${S3_VOCAB_PATH}" \
  --jdbc-url "${JDBC_URL}" \
  --db-user "${POSTGRES_USER}" \
  --sql-dir /home/hadoop/workspace/sql/omop_cdm_v54 \
  "$@"

echo "=== PostgreSQL OMOP CDM v5.4 Row Count Summary ==="
docker compose exec -T postgres psql -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -c "
SELECT table_schema || '.' || table_name AS table_name,
       (xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text::int AS row_count
FROM information_schema.tables
WHERE (table_schema = 'cdm' AND table_name IN (
    'location', 'care_site', 'provider', 'person', 'death', 'observation_period',
    'visit_occurrence', 'visit_detail', 'condition_occurrence', 'drug_exposure',
    'procedure_occurrence', 'measurement', 'observation', 'payer_plan_period',
    'cdm_source', 'concept', 'concept_relationship'
)) OR (table_schema = 'etl_crosswalk' AND table_name = 'person_id_map')
ORDER BY table_schema, table_name;
"
