"""Unit tests for FHIR R4 ingestion & bulk export (HAPI FHIR/LocalStack + mocked HealthLake)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from health_it_pipeline.config import AwsHealthLakeConfig, HapiFhirConfig, S3Config
from health_it_pipeline.fhir_io import (
    _sanitize_resource_for_hapi,
    build_transaction_bundles,
    run_aws_healthlake_import_export,
    run_local_hapi_export,
    select_bounded_cohort,
    sync_local_fhir_direct_to_s3,
    trigger_and_download_hapi_export,
)

FIXTURE_FHIR_DIR = Path(__file__).parent / "fixtures" / "fhir"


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


def test_select_bounded_cohort_is_deterministic_and_links_references() -> None:
    cohort = select_bounded_cohort(FIXTURE_FHIR_DIR, max_patients=1)
    assert [p["id"] for p in cohort["Patient"]] == ["pat-001"]
    assert [e["id"] for e in cohort["Encounter"]] == ["enc-001"]
    assert [m["id"] for m in cohort["MedicationRequest"]] == ["mr-001"]
    # mr-001 uses inline medicationCodeableConcept, so Medication/med-001 is not needed
    assert cohort["Medication"] == []
    assert [o["id"] for o in cohort["Organization"]] == ["org-001"]
    assert [p["id"] for p in cohort["Practitioner"]] == ["prac-001"]
    assert [r["id"] for r in cohort["PractitionerRole"]] == ["role-001"]

    cohort_two = select_bounded_cohort(FIXTURE_FHIR_DIR, max_patients=2)
    assert [p["id"] for p in cohort_two["Patient"]] == ["pat-001", "pat-002"]
    # mr-002 references Medication/med-001
    assert [m["id"] for m in cohort_two["Medication"]] == ["med-001"]


def test_build_transaction_bundles_chunks_and_uses_put() -> None:
    resources = [
        {"resourceType": "Patient", "id": f"p-{i}"} for i in range(5)
    ]
    bundles = build_transaction_bundles(resources, batch_size=2)
    assert len(bundles) == 3
    assert [len(b["entry"]) for b in bundles] == [2, 2, 1]
    first_entry = bundles[0]["entry"][0]
    assert first_entry["request"] == {"method": "PUT", "url": "Patient/p-0"}
    assert bundles[0]["type"] == "transaction"


def test_run_local_hapi_export_round_trip() -> None:
    posted_types: list[str] = []
    poll_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_count
        if request.method == "POST" and request.url.path == "/fhir":
            body = json.loads(request.content.decode("utf-8"))
            rt = body["entry"][0]["resource"]["resourceType"]
            posted_types.append(rt)
            return httpx.Response(
                200,
                json={"resourceType": "Bundle", "type": "transaction-response"},
            )
        if request.method == "GET" and request.url.path == "/fhir/$export":
            return httpx.Response(
                202,
                headers={"Content-Location": "http://hapi.local/fhir/$export-poll-status?job=1"},
            )
        if request.method == "GET" and request.url.path == "/fhir/$export-poll-status":
            poll_count += 1
            if poll_count == 1:
                return httpx.Response(202)
            return httpx.Response(
                200,
                json={
                    "output": [
                        {"type": "Patient", "url": "http://hapi.local/fhir/Binary/1"},
                        {"type": "Encounter", "url": "http://hapi.local/fhir/Binary/2"},
                    ]
                },
            )
        if request.url.path == "/fhir/Binary/1":
            return httpx.Response(200, content=b'{"resourceType":"Patient","id":"pat-001"}\n')
        if request.url.path == "/fhir/Binary/2":
            return httpx.Response(200, content=b'{"resourceType":"Encounter","id":"enc-001"}\n')
        return httpx.Response(404)

    fake_s3 = _FakeS3Client()
    s3_cfg = S3Config(
        region="us-east-1",
        raw_fhir_bucket="raw",
        healthlake_export_bucket="export-bucket",
        glue_assets_bucket="assets",
        endpoint_url="http://localhost:4566",
        access_key_id="test",
        secret_access_key="test",
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as http_client:
        result = run_local_hapi_export(
            FIXTURE_FHIR_DIR,
            HapiFhirConfig(base_url="http://hapi.local/fhir"),
            s3_cfg,
            run_id="run-123",
            max_patients=2,
            http_client=http_client,
            s3_client=fake_s3,
        )

    # Verify dependency order: Organization & Practitioner before Patient before Encounter
    assert posted_types.index("Organization") < posted_types.index("Patient")
    assert posted_types.index("Practitioner") < posted_types.index("Patient")
    assert posted_types.index("Patient") < posted_types.index("Encounter")
    assert poll_count == 2
    assert result["uploaded_keys"] == [
        "export/run-123/Encounter.ndjson",
        "export/run-123/Patient.ndjson",
    ]
    assert ("export-bucket", "export/run-123/Patient.ndjson") in fake_s3.objects


def test_sync_local_fhir_direct_to_s3() -> None:
    fake_s3 = _FakeS3Client()
    s3_cfg = S3Config(
        region="us-east-1",
        raw_fhir_bucket="raw",
        healthlake_export_bucket="export-bucket",
        glue_assets_bucket="assets",
        endpoint_url="http://localhost:4566",
    )
    keys = sync_local_fhir_direct_to_s3(FIXTURE_FHIR_DIR, s3_cfg, "direct-run", s3_client=fake_s3)
    assert "export/direct-run/Patient.ndjson" in keys
    assert "export/direct-run/Organization.1700000000.ndjson" in keys


class _FakeHealthLakeClient:
    def __init__(
        self,
        *,
        import_terminal_status: str = "COMPLETED",
        export_terminal_status: str = "COMPLETED",
    ) -> None:
        self.import_terminal_status = import_terminal_status
        self.export_terminal_status = export_terminal_status
        self.import_calls = 0
        self.export_calls = 0
        self.start_import_kwargs: dict[str, Any] | None = None
        self.start_export_kwargs: dict[str, Any] | None = None
        self.describe_import_kwargs: list[dict[str, Any]] = []
        self.describe_export_kwargs: list[dict[str, Any]] = []

    def start_fhir_import_job(self, **kwargs: Any) -> dict[str, Any]:
        self.start_import_kwargs = kwargs
        return {"JobId": "imp-1"}

    def describe_fhir_import_job(self, **kwargs: Any) -> dict[str, Any]:
        self.describe_import_kwargs.append(kwargs)
        self.import_calls += 1
        status = "IN_PROGRESS" if self.import_calls == 1 else self.import_terminal_status
        return {
            "ImportJobProperties": {
                "JobId": "imp-1",
                "JobStatus": status,
                "Message": "Synthetic import error" if status != "COMPLETED" else "",
            }
        }

    def start_fhir_export_job(self, **kwargs: Any) -> dict[str, Any]:
        self.start_export_kwargs = kwargs
        return {"JobId": "exp-1"}

    def describe_fhir_export_job(self, **kwargs: Any) -> dict[str, Any]:
        self.describe_export_kwargs.append(kwargs)
        self.export_calls += 1
        status = self.export_terminal_status
        return {
            "ExportJobProperties": {
                "JobId": "exp-1",
                "JobStatus": status,
                "Message": "Synthetic export error" if status != "COMPLETED" else "",
            }
        }


def test_run_aws_healthlake_import_export_mocked() -> None:
    fake_s3 = _FakeS3Client()
    fake_hl = _FakeHealthLakeClient()
    aws_cfg = AwsHealthLakeConfig(
        region="us-east-1",
        datastore_id="ds-123",
        data_access_role_arn="arn:aws:iam::123456789012:role/healthlake",
        raw_fhir_bucket="raw-bucket",
        healthlake_export_bucket="export-bucket",
        kms_key_id="arn:aws:kms:us-east-1:123456789012:key/test-key",
    )
    result = run_aws_healthlake_import_export(
        FIXTURE_FHIR_DIR,
        aws_cfg,
        run_id="aws-run-1",
        s3_client=fake_s3,
        healthlake_client=fake_hl,
        poll_interval_seconds=0.0,
    )
    assert result["import_job_id"] == "imp-1"
    assert result["export_job_id"] == "exp-1"
    assert result["s3_prefix"] == "s3://export-bucket/export/aws-run-1/"
    assert ("raw-bucket", "import/aws-run-1/Patient.ndjson") in fake_s3.objects

    # Assert exact AWS HealthLake API request parameters
    assert fake_hl.start_import_kwargs == {
        "JobName": "import-aws-run-1",
        "InputDataConfig": {"S3Uri": "s3://raw-bucket/import/aws-run-1/"},
        "JobOutputDataConfig": {
            "S3Configuration": {
                "S3Uri": "s3://raw-bucket/import-output/aws-run-1/",
                "KmsKeyId": "arn:aws:kms:us-east-1:123456789012:key/test-key",
            }
        },
        "DatastoreId": "ds-123",
        "DataAccessRoleArn": "arn:aws:iam::123456789012:role/healthlake",
    }
    assert fake_hl.start_export_kwargs == {
        "JobName": "export-aws-run-1",
        "OutputDataConfig": {
            "S3Configuration": {
                "S3Uri": "s3://export-bucket/export/aws-run-1/",
                "KmsKeyId": "arn:aws:kms:us-east-1:123456789012:key/test-key",
            }
        },
        "DatastoreId": "ds-123",
        "DataAccessRoleArn": "arn:aws:iam::123456789012:role/healthlake",
    }
    assert fake_hl.describe_import_kwargs == [
        {"DatastoreId": "ds-123", "JobId": "imp-1"},
        {"DatastoreId": "ds-123", "JobId": "imp-1"},
    ]
    assert fake_hl.describe_export_kwargs == [{"DatastoreId": "ds-123", "JobId": "exp-1"}]


@pytest.mark.parametrize(
    ("import_status", "export_status", "expected_match"),
    [
        ("FAILED", "COMPLETED", "FAILED"),
        ("COMPLETED_WITH_ERRORS", "COMPLETED", "COMPLETED_WITH_ERRORS"),
        ("COMPLETED", "FAILED", "FAILED"),
        ("COMPLETED", "COMPLETED_WITH_ERRORS", "COMPLETED_WITH_ERRORS"),
    ],
)
def test_run_aws_healthlake_fails_fast_on_job_error(
    import_status: str,
    export_status: str,
    expected_match: str,
) -> None:
    fake_s3 = _FakeS3Client()
    fake_hl = _FakeHealthLakeClient(
        import_terminal_status=import_status,
        export_terminal_status=export_status,
    )
    aws_cfg = AwsHealthLakeConfig(
        region="us-east-1",
        datastore_id="ds-123",
        data_access_role_arn="arn:aws:iam::123456789012:role/healthlake",
        raw_fhir_bucket="raw-bucket",
        healthlake_export_bucket="export-bucket",
    )
    with pytest.raises(RuntimeError, match=expected_match):
        run_aws_healthlake_import_export(
            FIXTURE_FHIR_DIR,
            aws_cfg,
            run_id="aws-run-fail",
            s3_client=fake_s3,
            healthlake_client=fake_hl,
            poll_interval_seconds=0.0,
        )


def test_sanitize_resource_for_hapi_strips_out_of_scope_refs_and_preserves_clinical_fields() -> (
    None
):
    eob_raw = {
        "resourceType": "ExplanationOfBenefit",
        "id": "eob-1",
        "patient": {"reference": "Patient/pat-001"},
        "claim": {"reference": "Claim/claim-1"},
        "careTeam": [{"provider": {"reference": "Practitioner/prac-1"}}],
        "facility": {"reference": "Location/loc-1"},
        "provider": {"reference": "Organization/org-1"},
        "referral": {"reference": "ServiceRequest/sr-1"},
        "billablePeriod": {"start": "2024-01-01", "end": "2024-12-31"},
        "contained": [{"resourceType": "Coverage", "id": "cov-1", "payor": [{"display": "BCBS"}]}],
        "insurance": [{"focal": True, "coverage": {"reference": "#cov-1"}}],
        "item": [{"sequence": 1, "encounter": [{"reference": "Encounter/enc-1"}]}],
    }
    eob_clean = _sanitize_resource_for_hapi(eob_raw)
    for stripped in ("claim", "careTeam", "facility", "provider", "referral"):
        assert stripped not in eob_clean
    assert eob_clean["patient"] == {"reference": "Patient/pat-001"}
    assert eob_clean["billablePeriod"] == {"start": "2024-01-01", "end": "2024-12-31"}
    assert eob_clean["contained"] == eob_raw["contained"]
    assert eob_clean["insurance"] == eob_raw["insurance"]
    assert eob_clean["item"] == [{"sequence": 1}]
    # Original dict must not be mutated
    assert "claim" in eob_raw

    mr_raw = {
        "resourceType": "MedicationRequest",
        "id": "mr-1",
        "subject": {"reference": "Patient/pat-001"},
        "encounter": {"reference": "Encounter/enc-001"},
        "medicationReference": {"reference": "Medication/med-001"},
        "requester": {"reference": "Practitioner/prac-001"},
        "reasonReference": [{"reference": "Condition/cond-001"}],
    }
    mr_clean = _sanitize_resource_for_hapi(mr_raw)
    assert "requester" not in mr_clean
    assert "reasonReference" not in mr_clean
    assert mr_clean["medicationReference"] == {"reference": "Medication/med-001"}
    assert mr_clean["subject"] == {"reference": "Patient/pat-001"}


def test_trigger_hapi_export_error_and_timeout_paths() -> None:
    # 1. Non-202 kickoff fails fast
    def kickoff_500(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Internal Server Error")

    with (
        httpx.Client(transport=httpx.MockTransport(kickoff_500)) as client,
        pytest.raises(RuntimeError, match="kickoff failed"),
    ):
        trigger_and_download_hapi_export(client, "http://hapi.local/fhir")

    # 2. Missing Content-Location header fails fast
    def missing_location(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(202)

    with (
        httpx.Client(transport=httpx.MockTransport(missing_location)) as client,
        pytest.raises(RuntimeError, match="Content-Location"),
    ):
        trigger_and_download_hapi_export(client, "http://hapi.local/fhir")

    # 3. Poll returns HTTP 500 fails fast
    def poll_500(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fhir/$export":
            return httpx.Response(
                202, headers={"Content-Location": "http://hapi.local/fhir/$export-poll-status"}
            )
        return httpx.Response(500, text="Poll failed")

    with (
        httpx.Client(transport=httpx.MockTransport(poll_500)) as client,
        pytest.raises(RuntimeError, match="poll failed"),
    ):
        trigger_and_download_hapi_export(
            client, "http://hapi.local/fhir", poll_interval_seconds=0.0
        )

    # 4. Poll stays 202 past timeout raises TimeoutError
    def always_202(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fhir/$export":
            return httpx.Response(
                202, headers={"Content-Location": "http://hapi.local/fhir/$export-poll-status"}
            )
        return httpx.Response(202)

    with (
        httpx.Client(transport=httpx.MockTransport(always_202)) as client,
        pytest.raises(TimeoutError, match="did not complete"),
    ):
        trigger_and_download_hapi_export(
            client,
            "http://hapi.local/fhir",
            poll_interval_seconds=0.01,
            timeout_seconds=0.02,
        )
