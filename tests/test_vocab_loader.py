"""Unit tests for OHDSI Athena vocabulary fixture integrity, CLI helpers, and Parquet/S3 staging."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from health_it_pipeline import vocab as vocab_mod
from health_it_pipeline.config import PostgresConfig, S3Config
from health_it_pipeline.vocab import (
    FIXTURE_ATHENA_DIR,
    build_vocab_parquet_files,
    extract_vocabulary_version,
    load_vocab_to_postgres,
    resolve_vocab_dir,
    stage_vocab_parquet_to_s3,
)

REQUIRED_HARDCODED_CONCEPTS: set[int] = {
    0,
    8507,
    8532,
    8527,
    8516,
    8515,
    8657,
    8557,
    38003563,
    38003564,
    9201,
    9202,
    9203,
    5083,
    581476,
    42898160,
    32817,
    32838,
    32818,
    756265,
}


class _FakeS3Client:
    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], bytes] = {}

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        if Bucket not in self.buckets:
            from botocore.exceptions import ClientError

            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket")
        return {}

    def create_bucket(self, *, Bucket: str, **_kwargs: Any) -> dict[str, Any]:
        self.buckets.add(Bucket)
        return {}

    def put_object(
        self, *, Bucket: str, Key: str, Body: bytes, **_kwargs: Any
    ) -> dict[str, Any]:
        self.buckets.add(Bucket)
        self.objects[(Bucket, Key)] = Body
        return {}

    def upload_file(self, filename: str, bucket: str, key: str) -> None:
        self.buckets.add(bucket)
        self.objects[(bucket, key)] = Path(filename).read_bytes()


def test_athena_fixture_contains_required_concepts_adversarial_rows_and_valid_fks() -> None:
    def _read_tsv(name: str) -> list[dict[str, str]]:
        with (FIXTURE_ATHENA_DIR / name).open("r", encoding="utf-8", newline="") as fh:
            return list(csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE))

    domains = {r["domain_id"] for r in _read_tsv("DOMAIN.csv")}
    vocabs = {r["vocabulary_id"] for r in _read_tsv("VOCABULARY.csv")}
    classes = {r["concept_class_id"] for r in _read_tsv("CONCEPT_CLASS.csv")}
    rels = {r["relationship_id"] for r in _read_tsv("RELATIONSHIP.csv")}
    concepts = _read_tsv("CONCEPT.csv")
    concept_rels = _read_tsv("CONCEPT_RELATIONSHIP.csv")

    concept_ids = {int(c["concept_id"]) for c in concepts}
    missing = REQUIRED_HARDCODED_CONCEPTS - concept_ids
    assert not missing, f"Fixture CONCEPT.csv missing required OMOP concepts: {sorted(missing)}"

    # Real OHDSI concepts stay < 2_000_000_000; synthetic adversarial test concepts live in
    # the OHDSI-standard custom local range [2_000_000_000, 2_147_483_647] (32-bit int safe).
    synthetic_codes = {
        "CLASS-001",
        "DEP-STD-001",
        "DEP-SRC-001",
        "FANOUT-001",
        "DUP-CODE-001",
        "STD-NOMAP-001",
        "NONSTD-NOMAP-001",
        "XDOM-001",
        "OBS-NUM-001",
    }
    for c in concepts:
        cid = int(c["concept_id"])
        if c["concept_code"] in synthetic_codes:
            assert 2_000_000_000 <= cid <= 2_147_483_647
        else:
            assert cid < 2_000_000_000

    # Ensure fixture exercises unescaped double-quotes, Classification, and invalid concepts
    assert any('"' in c["concept_name"] for c in concepts)
    assert any(c["standard_concept"] == "C" for c in concepts)
    assert any(c["invalid_reason"] == "D" for c in concepts)

    # Ensure CONCEPT_RELATIONSHIP.csv contains non-'Maps to' and invalid decoy rows
    assert any(cr["relationship_id"] != "Maps to" for cr in concept_rels)
    assert any(cr["invalid_reason"] == "D" for cr in concept_rels)
    assert any(cr["invalid_reason"] == "U" for cr in concept_rels)

    for c in concepts:
        assert c["domain_id"] in domains
        assert c["vocabulary_id"] in vocabs
        assert c["concept_class_id"] in classes

    for cr in concept_rels:
        assert int(cr["concept_id_1"]) in concept_ids
        assert int(cr["concept_id_2"]) in concept_ids
        assert cr["relationship_id"] in rels


def test_resolve_vocab_dir_modes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert resolve_vocab_dir(None, use_fixtures=True) == FIXTURE_ATHENA_DIR
    assert resolve_vocab_dir(tmp_path, use_fixtures=False) == tmp_path

    # Default directory absent -> FileNotFoundError
    missing_default = tmp_path / "missing_athena"
    monkeypatch.setattr(vocab_mod, "DEFAULT_ATHENA_DIR", missing_default)
    with pytest.raises(FileNotFoundError, match="OHDSI Athena vocabularies not found"):
        resolve_vocab_dir(None, use_fixtures=False)

    # Default directory present with CONCEPT.csv -> returned
    present_default = tmp_path / "present_athena"
    present_default.mkdir()
    (present_default / "CONCEPT.csv").write_text("concept_id\n0\n", encoding="utf-8")
    monkeypatch.setattr(vocab_mod, "DEFAULT_ATHENA_DIR", present_default)
    assert resolve_vocab_dir(None, use_fixtures=False) == present_default


def test_extract_vocabulary_version_and_edge_cases(tmp_path: Path) -> None:
    assert extract_vocabulary_version(FIXTURE_ATHENA_DIR) == "v5.0 2025-01-01"

    # Missing VOCABULARY.csv raises FileNotFoundError
    with pytest.raises(FileNotFoundError):
        extract_vocabulary_version(tmp_path)

    # Missing 'None' row falls back to default string
    vocab_csv = tmp_path / "VOCABULARY.csv"
    vocab_csv.write_text(
        "vocabulary_id\tvocabulary_name\tvocabulary_reference\tvocabulary_version\tvocabulary_concept_id\n"
        "SNOMED\tSNOMED\tref\t2025\t0\n",
        encoding="utf-8",
    )
    assert extract_vocabulary_version(tmp_path) == "v5.0 (unknown)"

    # Long version is truncated to 20 chars to satisfy cdm.cdm_source.vocabulary_version varchar(20)
    vocab_csv.write_text(
        "vocabulary_id\tvocabulary_name\tvocabulary_reference\tvocabulary_version\tvocabulary_concept_id\n"
        "None\tOMOP\tref\tv5.0 2025-01-01-EXTRA-LONG-SUFFIX\t0\n",
        encoding="utf-8",
    )
    truncated = extract_vocabulary_version(tmp_path)
    assert len(truncated) == 20
    assert truncated == "v5.0 2025-01-01-EXTR"


def test_build_vocab_parquet_filters_decoys_and_flushes_multi_batch(tmp_path: Path) -> None:
    # Force multi-batch flushing (batch_size=2) across all rows
    outputs = build_vocab_parquet_files(FIXTURE_ATHENA_DIR, tmp_path, batch_size=2)
    concept_tbl = pq.read_table(outputs["concept"])
    rel_tbl = pq.read_table(outputs["concept_relationship"])

    with (FIXTURE_ATHENA_DIR / "CONCEPT.csv").open("r", encoding="utf-8", newline="") as fh:
        expected_concept_rows = list(csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE))
    assert concept_tbl.num_rows == len(expected_concept_rows)
    # Verify unescaped-quote concept_name row (1596977) parsed cleanly into Parquet
    assert 1596977 in concept_tbl.column("concept_id").to_pylist()

    with (FIXTURE_ATHENA_DIR / "CONCEPT_RELATIONSHIP.csv").open(
        "r", encoding="utf-8", newline=""
    ) as fh:
        all_rel_rows = list(csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE))
    expected_active_maps_to = [
        (int(r["concept_id_1"]), int(r["concept_id_2"]))
        for r in all_rel_rows
        if r["relationship_id"] == "Maps to" and not (r.get("invalid_reason") or "").strip()
    ]
    actual_pairs = list(
        zip(
            rel_tbl.column("concept_id_1").to_pylist(),
            rel_tbl.column("concept_id_2").to_pylist(),
            strict=True,
        )
    )
    # Strictly fewer rows than input because Mapped from, Is a, 'D', and 'U' decoys were filtered
    assert rel_tbl.num_rows < len(all_rel_rows)
    assert actual_pairs == expected_active_maps_to
    assert set(rel_tbl.column("relationship_id").to_pylist()) == {"Maps to"}
    # Explicitly verify decoy pairs were excluded
    assert (320128, 1569171) not in actual_pairs  # Mapped from
    assert (320128, 2000000001) not in actual_pairs  # Is a
    assert (1569171, 201826) not in actual_pairs  # invalid_reason = 'D'
    assert (1567956, 320128) not in actual_pairs  # invalid_reason = 'U'


def test_stage_vocab_parquet_to_s3() -> None:
    fake_s3 = _FakeS3Client()
    s3_cfg = S3Config(
        region="us-east-1",
        raw_fhir_bucket="raw",
        healthlake_export_bucket="export",
        glue_assets_bucket="glue-assets",
        endpoint_url="http://localhost:4566",
    )
    result = stage_vocab_parquet_to_s3(FIXTURE_ATHENA_DIR, s3_cfg, s3_client=fake_s3)
    assert result["vocabulary_version"] == "v5.0 2025-01-01"
    assert ("glue-assets", "vocab/concept/part-00000.parquet") in fake_s3.objects
    assert ("glue-assets", "vocab/concept_relationship/part-00000.parquet") in fake_s3.objects
    meta = json.loads(fake_s3.objects[("glue-assets", "vocab/metadata.json")].decode("utf-8"))
    assert meta["vocabulary_version"] == "v5.0 2025-01-01"


def test_load_vocab_to_postgres_missing_required_file_raises(tmp_path: Path) -> None:
    pg_cfg = PostgresConfig(
        host="localhost", port=5432, database="omop", user="omop_admin", password="pw"
    )
    with pytest.raises(FileNotFoundError, match="Required Athena file missing"):
        load_vocab_to_postgres(tmp_path, pg_cfg)


def test_load_vocab_to_postgres_executes_copy_and_skips_optional_tsvs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executed_sql: list[str] = []
    copy_stmts: list[str] = []
    copied_payloads: list[bytes] = []
    last_copied_rows = 0
    committed = False

    class _FakeCopy:
        def __init__(self) -> None:
            self._buf = bytearray()

        def __enter__(self) -> _FakeCopy:
            return self

        def __exit__(self, *_args: Any) -> None:
            nonlocal last_copied_rows
            payload = bytes(self._buf)
            copied_payloads.append(payload)
            # Count data rows (excluding TSV header line)
            last_copied_rows = max(0, len(payload.decode("utf-8").splitlines()) - 1)

        def write(self, data: bytes) -> None:
            self._buf.extend(data)

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def execute(self, query: Any) -> None:
            rendered = query.as_string(None) if hasattr(query, "as_string") else str(query)
            executed_sql.append(rendered)

        def copy(self, stmt: Any) -> _FakeCopy:
            rendered = stmt.as_string(None) if hasattr(stmt, "as_string") else str(stmt)
            copy_stmts.append(rendered)
            return _FakeCopy()

        def fetchone(self) -> tuple[int]:
            return (last_copied_rows,)

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            nonlocal committed
            committed = True

    monkeypatch.setattr(vocab_mod.psycopg, "connect", lambda **_kwargs: _FakeConn())

    pg_cfg = PostgresConfig(
        host="localhost", port=5432, database="omop", user="omop_admin", password="pw"
    )
    counts = load_vocab_to_postgres(FIXTURE_ATHENA_DIR, pg_cfg)

    assert committed is True
    expected_required = [
        ("domain", "DOMAIN.csv", 3),
        ("vocabulary", "VOCABULARY.csv", 5),
        ("concept_class", "CONCEPT_CLASS.csv", 3),
        ("relationship", "RELATIONSHIP.csv", 6),
        ("concept", "CONCEPT.csv", 10),
        ("concept_relationship", "CONCEPT_RELATIONSHIP.csv", 6),
    ]
    assert len(copy_stmts) == len(expected_required)
    assert len(copied_payloads) == len(expected_required)
    for (req_tbl, filename, expected_ncols), payload in zip(
        expected_required, copied_payloads, strict=True
    ):
        lines = payload.decode("utf-8").splitlines()
        expected_lines = (FIXTURE_ATHENA_DIR / filename).read_text(encoding="utf-8").splitlines()
        assert counts[req_tbl] == len(expected_lines) - 1
        assert len(lines[0].split("\t")) == expected_ncols
        assert all(len(row.split("\t")) == expected_ncols for row in lines[1:])

    # Verify unescaped-quote concept row 1596977 is streamed intact into COPY for cdm.concept
    concept_payload = copied_payloads[4].decode("utf-8")
    assert '1596977\tInsulin 100 UNT/ML "Regular" Injectable Solution' in concept_payload

    for opt_tbl in ("concept_synonym", "concept_ancestor", "drug_strength"):
        assert counts[opt_tbl] == 0

    assert all(
        "FORMAT csv, DELIMITER E'\\t', QUOTE E'\\b', HEADER true" in stmt for stmt in copy_stmts
    )
    assert any("DROP CONSTRAINT" in q for q in executed_sql)
    assert any("DROP INDEX" in q for q in executed_sql)
    assert any("TRUNCATE TABLE" in q for q in executed_sql)
