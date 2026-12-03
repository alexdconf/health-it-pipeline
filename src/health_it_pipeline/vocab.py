"""OHDSI Athena vocabulary loader for PostgreSQL `cdm.*` tables and S3 Parquet staging."""

from __future__ import annotations

import argparse
import csv
import json
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from health_it_pipeline.config import PostgresConfig, S3Config
from health_it_pipeline.fhir_io import create_s3_client, ensure_bucket_exists

DEFAULT_ATHENA_DIR = Path("data/athena")
FIXTURE_ATHENA_DIR = Path("tests/fixtures/athena")

# Ordered vocabulary tables and their source Athena TSV filenames
VOCAB_TABLES: tuple[tuple[str, str, bool], ...] = (
    ("domain", "DOMAIN.csv", True),
    ("vocabulary", "VOCABULARY.csv", True),
    ("concept_class", "CONCEPT_CLASS.csv", True),
    ("relationship", "RELATIONSHIP.csv", True),
    ("concept", "CONCEPT.csv", True),
    ("concept_relationship", "CONCEPT_RELATIONSHIP.csv", True),
    ("concept_synonym", "CONCEPT_SYNONYM.csv", False),
    ("concept_ancestor", "CONCEPT_ANCESTOR.csv", False),
    ("drug_strength", "DRUG_STRENGTH.csv", False),
)

CONCEPT_PARQUET_SCHEMA = pa.schema(
    [
        ("concept_id", pa.int32()),
        ("domain_id", pa.string()),
        ("vocabulary_id", pa.string()),
        ("standard_concept", pa.string()),
        ("concept_code", pa.string()),
        ("invalid_reason", pa.string()),
    ]
)

CONCEPT_REL_PARQUET_SCHEMA = pa.schema(
    [
        ("concept_id_1", pa.int32()),
        ("concept_id_2", pa.int32()),
        ("relationship_id", pa.string()),
        ("invalid_reason", pa.string()),
    ]
)


def resolve_vocab_dir(vocab_dir: Path | None, *, use_fixtures: bool) -> Path:
    """Resolve the Athena vocabulary directory from CLI flags."""
    if use_fixtures:
        return FIXTURE_ATHENA_DIR
    if vocab_dir is not None:
        return vocab_dir
    if DEFAULT_ATHENA_DIR.exists() and (DEFAULT_ATHENA_DIR / "CONCEPT.csv").exists():
        return DEFAULT_ATHENA_DIR
    raise FileNotFoundError(
        f"OHDSI Athena vocabularies not found in {DEFAULT_ATHENA_DIR}. "
        "See docs/ohdsi/athena_vocabularies.md for download instructions, "
        "or pass --use-fixtures for the compact checked-in test fixture."
    )


def extract_vocabulary_version(vocab_dir: Path) -> str:
    """Read `vocabulary_version` for `vocabulary_id = 'None'` from VOCABULARY.csv."""
    vocab_csv = vocab_dir / "VOCABULARY.csv"
    if not vocab_csv.exists():
        raise FileNotFoundError(f"Required Athena file missing: {vocab_csv}")

    with vocab_csv.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
        for row in reader:
            if row.get("vocabulary_id") == "None":
                version = (row.get("vocabulary_version") or "").strip()
                if version:
                    return version[:20]
    return "v5.0 (unknown)"


def _drop_vocab_dependent_constraints(conn: psycopg.Connection[Any]) -> None:
    """Drop FK and PK constraints in `cdm` that block truncating/reloading vocabulary tables."""
    with conn.cursor() as cur:
        cur.execute(
            """
            DO $$
            DECLARE
                rec RECORD;
            BEGIN
                FOR rec IN
                    SELECT conrelid::regclass AS table_name, conname
                    FROM pg_constraint
                    WHERE connamespace = 'cdm'::regnamespace
                      AND contype = 'f'
                LOOP
                    EXECUTE format(
                        'ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I',
                        rec.table_name,
                        rec.conname
                    );
                END LOOP;

                FOR rec IN
                    SELECT conrelid::regclass AS table_name, conname
                    FROM pg_constraint
                    WHERE connamespace = 'cdm'::regnamespace
                      AND contype = 'p'
                      AND conrelid::regclass::text IN (
                          'cdm.domain',
                          'cdm.vocabulary',
                          'cdm.concept_class',
                          'cdm.relationship',
                          'cdm.concept'
                      )
                LOOP
                    EXECUTE format(
                        'ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I',
                        rec.table_name,
                        rec.conname
                    );
                END LOOP;

                FOR rec IN
                    SELECT schemaname, indexname
                    FROM pg_indexes
                    WHERE schemaname = 'cdm'
                      AND tablename IN (
                          'domain',
                          'vocabulary',
                          'concept_class',
                          'relationship',
                          'concept',
                          'concept_relationship',
                          'concept_synonym',
                          'concept_ancestor',
                          'drug_strength'
                      )
                LOOP
                    EXECUTE format(
                        'DROP INDEX IF EXISTS %I.%I',
                        rec.schemaname,
                        rec.indexname
                    );
                END LOOP;
            END
            $$;
            """
        )


def load_vocab_to_postgres(vocab_dir: Path, pg_cfg: PostgresConfig) -> dict[str, int]:
    """Load Athena tab-delimited CSVs into PostgreSQL `cdm.*` vocabulary tables via COPY."""
    for _, filename, required in VOCAB_TABLES:
        path = vocab_dir / filename
        if required and not path.exists():
            raise FileNotFoundError(f"Required Athena file missing: {path}")

    loaded_counts: dict[str, int] = {}
    with psycopg.connect(
        host=pg_cfg.host,
        port=pg_cfg.port,
        dbname=pg_cfg.database,
        user=pg_cfg.user,
        password=pg_cfg.password,
    ) as conn:
        _drop_vocab_dependent_constraints(conn)

        with conn.cursor() as cur:
            for table_name, _, _ in reversed(VOCAB_TABLES):
                cur.execute(
                    sql.SQL("TRUNCATE TABLE {}.{}").format(
                        sql.Identifier("cdm"), sql.Identifier(table_name)
                    )
                )

            for table_name, filename, _ in VOCAB_TABLES:
                path = vocab_dir / filename
                if not path.exists():
                    loaded_counts[table_name] = 0
                    continue

                copy_stmt = sql.SQL(
                    "COPY {}.{} FROM STDIN WITH "
                    "(FORMAT csv, DELIMITER E'\\t', QUOTE E'\\b', HEADER true)"
                ).format(sql.Identifier("cdm"), sql.Identifier(table_name))

                with path.open("rb") as fh, cur.copy(copy_stmt) as copy:
                    while chunk := fh.read(1024 * 1024):
                        copy.write(chunk)

                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                        sql.Identifier("cdm"), sql.Identifier(table_name)
                    )
                )
                row = cur.fetchone()
                loaded_counts[table_name] = int(row[0]) if row else 0

        conn.commit()
    return loaded_counts


def build_vocab_parquet_files(
    vocab_dir: Path,
    output_dir: Path,
    *,
    batch_size: int = 200_000,
) -> dict[str, Path]:
    """Convert Athena CONCEPT.csv and filtered CONCEPT_RELATIONSHIP.csv into compact Parquet."""
    concept_csv = vocab_dir / "CONCEPT.csv"
    rel_csv = vocab_dir / "CONCEPT_RELATIONSHIP.csv"
    if not concept_csv.exists() or not rel_csv.exists():
        raise FileNotFoundError(f"CONCEPT.csv and CONCEPT_RELATIONSHIP.csv required in {vocab_dir}")

    output_dir.mkdir(parents=True, exist_ok=True)
    concept_out = output_dir / "concept.parquet"
    rel_out = output_dir / "concept_relationship.parquet"

    # Stream CONCEPT.csv -> concept.parquet
    with (
        concept_csv.open("r", encoding="utf-8", newline="") as fh,
        pq.ParquetWriter(concept_out, CONCEPT_PARQUET_SCHEMA, compression="snappy") as writer,
    ):
        reader = csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
        cols: dict[str, list[Any]] = {name: [] for name in CONCEPT_PARQUET_SCHEMA.names}

        def _flush_concept() -> None:
            if not cols["concept_id"]:
                return
            table = pa.table(cols, schema=CONCEPT_PARQUET_SCHEMA)
            writer.write_table(table)
            for buf in cols.values():
                buf.clear()

        for row in reader:
            cid_raw = row.get("concept_id")
            if not cid_raw:
                continue
            cols["concept_id"].append(int(cid_raw))
            cols["domain_id"].append(row.get("domain_id") or "")
            cols["vocabulary_id"].append(row.get("vocabulary_id") or "")
            std = (row.get("standard_concept") or "").strip()
            cols["standard_concept"].append(std or None)
            cols["concept_code"].append(row.get("concept_code") or "")
            inv = (row.get("invalid_reason") or "").strip()
            cols["invalid_reason"].append(inv or None)
            if len(cols["concept_id"]) >= batch_size:
                _flush_concept()
        _flush_concept()

    # Stream CONCEPT_RELATIONSHIP.csv (filtered to active 'Maps to') -> concept_relationship.parquet
    with (
        rel_csv.open("r", encoding="utf-8", newline="") as fh,
        pq.ParquetWriter(rel_out, CONCEPT_REL_PARQUET_SCHEMA, compression="snappy") as writer,
    ):
        reader = csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
        rel_cols: dict[str, list[Any]] = {name: [] for name in CONCEPT_REL_PARQUET_SCHEMA.names}

        def _flush_rel() -> None:
            if not rel_cols["concept_id_1"]:
                return
            table = pa.table(rel_cols, schema=CONCEPT_REL_PARQUET_SCHEMA)
            writer.write_table(table)
            for buf in rel_cols.values():
                buf.clear()

        for row in reader:
            if row.get("relationship_id") != "Maps to":
                continue
            inv = (row.get("invalid_reason") or "").strip()
            if inv:
                continue
            rel_cols["concept_id_1"].append(int(row["concept_id_1"]))
            rel_cols["concept_id_2"].append(int(row["concept_id_2"]))
            rel_cols["relationship_id"].append("Maps to")
            rel_cols["invalid_reason"].append(None)
            if len(rel_cols["concept_id_1"]) >= batch_size:
                _flush_rel()
        _flush_rel()

    return {"concept": concept_out, "concept_relationship": rel_out}


def stage_vocab_parquet_to_s3(
    vocab_dir: Path,
    s3_cfg: S3Config,
    *,
    prefix: str = "vocab",
    s3_client: Any | None = None,
) -> dict[str, Any]:
    """Build compact Parquet lookup tables and upload them to S3 under `<prefix>/`."""
    client = s3_client or create_s3_client(s3_cfg)
    if s3_cfg.endpoint_url:
        ensure_bucket_exists(client, s3_cfg.glue_assets_bucket, s3_cfg.region)

    vocab_version = extract_vocabulary_version(vocab_dir)
    clean_prefix = prefix.strip("/")
    uploaded_keys: list[str] = []

    with tempfile.TemporaryDirectory(prefix="omop_vocab_") as tmp_str:
        parquet_files = build_vocab_parquet_files(vocab_dir, Path(tmp_str))
        for table_name, local_path in parquet_files.items():
            key = f"{clean_prefix}/{table_name}/part-00000.parquet"
            client.upload_file(str(local_path), s3_cfg.glue_assets_bucket, key)
            uploaded_keys.append(key)

    meta_key = f"{clean_prefix}/metadata.json"
    client.put_object(
        Bucket=s3_cfg.glue_assets_bucket,
        Key=meta_key,
        Body=json.dumps({"vocabulary_version": vocab_version}).encode("utf-8"),
        ContentType="application/json",
    )
    uploaded_keys.append(meta_key)

    return {
        "vocabulary_version": vocab_version,
        "s3_vocab_prefix": f"s3://{s3_cfg.glue_assets_bucket}/{clean_prefix}/",
        "uploaded_keys": uploaded_keys,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Load OHDSI Athena vocabularies into PostgreSQL `cdm.*` and stage S3 Parquet."
    )
    parser.add_argument("--vocab-dir", type=Path, default=None)
    parser.add_argument(
        "--use-fixtures",
        action="store_true",
        help="Use the compact checked-in Athena fixture under tests/fixtures/athena/.",
    )
    parser.add_argument("--mode", choices=("local", "aws"), default="local")
    parser.add_argument("--skip-postgres", action="store_true")
    parser.add_argument("--skip-s3", action="store_true")
    parser.add_argument("--s3-prefix", default="vocab")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    vocab_dir = resolve_vocab_dir(args.vocab_dir, use_fixtures=args.use_fixtures)
    vocab_version = extract_vocabulary_version(vocab_dir)

    summary: dict[str, Any] = {
        "vocab_dir": str(vocab_dir),
        "vocabulary_version": vocab_version,
    }

    if not args.skip_postgres:
        pg_cfg = PostgresConfig.from_env()
        summary["postgres_counts"] = load_vocab_to_postgres(vocab_dir, pg_cfg)

    if not args.skip_s3:
        s3_cfg = S3Config.from_env(local=(args.mode == "local"))
        summary["s3_staging"] = stage_vocab_parquet_to_s3(
            vocab_dir, s3_cfg, prefix=args.s3_prefix
        )

    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
