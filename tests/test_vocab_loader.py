"""Unit tests for OHDSI Athena vocabulary fixture integrity and Parquet/S3 staging."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from health_it_pipeline.config import S3Config
from health_it_pipeline.vocab import (
    FIXTURE_ATHENA_DIR,
    build_vocab_parquet_files,
    extract_vocabulary_version,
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


def test_athena_fixture_contains_required_concepts_and_valid_fks() -> None:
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

    for c in concepts:
        assert c["domain_id"] in domains
        assert c["vocabulary_id"] in vocabs
        assert c["concept_class_id"] in classes

    for cr in concept_rels:
        assert int(cr["concept_id_1"]) in concept_ids
        assert int(cr["concept_id_2"]) in concept_ids
        assert cr["relationship_id"] in rels


def test_extract_vocabulary_version() -> None:
    version = extract_vocabulary_version(FIXTURE_ATHENA_DIR)
    assert version == "v5.0 2025-01-01"


def test_build_and_stage_vocab_parquet(tmp_path: Path) -> None:
    outputs = build_vocab_parquet_files(FIXTURE_ATHENA_DIR, tmp_path)
    concept_tbl = pq.read_table(outputs["concept"])
    rel_tbl = pq.read_table(outputs["concept_relationship"])

    assert concept_tbl.num_rows >= len(REQUIRED_HARDCODED_CONCEPTS)
    assert rel_tbl.num_rows > 0
    assert set(rel_tbl.column("relationship_id").to_pylist()) == {"Maps to"}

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
