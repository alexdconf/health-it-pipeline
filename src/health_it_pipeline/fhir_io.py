"""FHIR R4 ingestion & bulk NDJSON export for local (HAPI FHIR/LocalStack) and AWS HealthLake."""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

import boto3
import httpx
from botocore.exceptions import ClientError

from health_it_pipeline.config import AwsHealthLakeConfig, HapiFhirConfig, S3Config

# Strict dependency order for FHIR transaction bundle ingestion
INGESTION_ORDER: tuple[str, ...] = (
    "Location",
    "Organization",
    "Practitioner",
    "PractitionerRole",
    "Patient",
    "Encounter",
    "Medication",
    "Condition",
    "Observation",
    "MedicationRequest",
    "MedicationAdministration",
    "Procedure",
    "Immunization",
    "AllergyIntolerance",
    "ExplanationOfBenefit",
)

EXPORT_RESOURCE_TYPES: tuple[str, ...] = INGESTION_ORDER

PATIENT_REF_FIELD_BY_TYPE: dict[str, str] = {
    "Encounter": "subject",
    "Condition": "subject",
    "Observation": "subject",
    "MedicationRequest": "subject",
    "MedicationAdministration": "subject",
    "Procedure": "subject",
    "Immunization": "patient",
    "AllergyIntolerance": "patient",
    "ExplanationOfBenefit": "patient",
}


def _iter_ndjson(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped:
                yield json.loads(stripped)


def _extract_direct_id(reference: str | None, expected_type: str) -> str | None:
    if not reference:
        return None
    prefix = f"{expected_type}/"
    if reference.startswith(prefix):
        return reference[len(prefix) :].strip() or None
    return None


def _extract_identifier_value(reference: str | None) -> str | None:
    if not reference or "|" not in reference:
        return None
    return reference.split("|", 1)[1].strip() or None


def _find_resource_files(fhir_dir: Path, resource_type: str) -> list[Path]:
    exact = fhir_dir / f"{resource_type}.ndjson"
    timestamped = sorted(fhir_dir.glob(f"{resource_type}.*.ndjson"))
    files: list[Path] = []
    if exact.exists():
        files.append(exact)
    files.extend(p for p in timestamped if p != exact)
    return files


def select_bounded_cohort(
    fhir_dir: Path,
    max_patients: int,
) -> dict[str, list[dict[str, Any]]]:
    """Select a deterministic subset of patients and all linked clinical/reference resources."""
    if max_patients <= 0:
        raise ValueError("max_patients must be a positive integer")

    patient_files = _find_resource_files(fhir_dir, "Patient")
    if not patient_files:
        raise FileNotFoundError(f"No Patient.ndjson found in {fhir_dir}")

    all_patients: list[dict[str, Any]] = []
    for pf in patient_files:
        all_patients.extend(_iter_ndjson(pf))

    all_patients.sort(key=lambda r: str(r.get("id", "")))
    selected_patients = all_patients[:max_patients]
    selected_patient_ids = {str(p["id"]) for p in selected_patients if p.get("id")}

    cohort: dict[str, list[dict[str, Any]]] = {rt: [] for rt in INGESTION_ORDER}
    cohort["Patient"] = selected_patients

    referenced_medication_ids: set[str] = set()
    referenced_org_ids: set[str] = set()
    referenced_npi_values: set[str] = set()
    referenced_location_ids: set[str] = set()

    for resource_type, ref_field in PATIENT_REF_FIELD_BY_TYPE.items():
        for path in _find_resource_files(fhir_dir, resource_type):
            for rec in _iter_ndjson(path):
                ref_obj = rec.get(ref_field)
                ref_str = ref_obj.get("reference") if isinstance(ref_obj, dict) else None
                pid = _extract_direct_id(ref_str, "Patient")
                if pid not in selected_patient_ids:
                    continue
                cohort[resource_type].append(rec)

                if resource_type == "MedicationRequest":
                    med_ref = rec.get("medicationReference")
                    if isinstance(med_ref, dict):
                        med_id = _extract_direct_id(med_ref.get("reference"), "Medication")
                        if med_id:
                            referenced_medication_ids.add(med_id)

                if resource_type == "Encounter":
                    sp = rec.get("serviceProvider")
                    if isinstance(sp, dict):
                        org_ref = sp.get("reference")
                        org_id = _extract_direct_id(org_ref, "Organization") or (
                            _extract_identifier_value(org_ref)
                        )
                        if org_id:
                            referenced_org_ids.add(org_id)
                    for part in rec.get("participant") or []:
                        ind = part.get("individual") if isinstance(part, dict) else None
                        if isinstance(ind, dict):
                            npi = _extract_identifier_value(ind.get("reference"))
                            if npi:
                                referenced_npi_values.add(npi)
                    for loc_entry in rec.get("location") or []:
                        loc_ref = loc_entry.get("location") if isinstance(loc_entry, dict) else None
                        if isinstance(loc_ref, dict):
                            loc_id = _extract_direct_id(
                                loc_ref.get("reference"), "Location"
                            ) or _extract_identifier_value(loc_ref.get("reference"))
                            if loc_id:
                                referenced_location_ids.add(loc_id)

    # Filter Medication resources referenced by selected MedicationRequests
    for path in _find_resource_files(fhir_dir, "Medication"):
        for rec in _iter_ndjson(path):
            if str(rec.get("id", "")) in referenced_medication_ids:
                cohort["Medication"].append(rec)

    # Filter PractitionerRole & collect linked Practitioner NPIs and Organization IDs
    all_roles: list[dict[str, Any]] = []
    for path in _find_resource_files(fhir_dir, "PractitionerRole"):
        all_roles.extend(_iter_ndjson(path))

    for role in all_roles:
        prac = role.get("practitioner")
        prac_npi = None
        if isinstance(prac, dict):
            ident = prac.get("identifier")
            if isinstance(ident, dict) and ident.get("value"):
                prac_npi = str(ident["value"])
            elif prac.get("reference"):
                prac_npi = _extract_identifier_value(prac.get("reference"))
        if not referenced_npi_values or (prac_npi and prac_npi in referenced_npi_values):
            cohort["PractitionerRole"].append(role)
            org = role.get("organization")
            if isinstance(org, dict):
                ident = org.get("identifier")
                if isinstance(ident, dict) and ident.get("value"):
                    referenced_org_ids.add(str(ident["value"]))
                elif org.get("reference"):
                    org_id = _extract_direct_id(
                        org.get("reference"), "Organization"
                    ) or _extract_identifier_value(org.get("reference"))
                    if org_id:
                        referenced_org_ids.add(org_id)

    # Filter Practitioners matching referenced NPIs (or all if none were referenced)
    for path in _find_resource_files(fhir_dir, "Practitioner"):
        for rec in _iter_ndjson(path):
            npis = {
                str(ident.get("value"))
                for ident in (rec.get("identifier") or [])
                if isinstance(ident, dict) and ident.get("value")
            }
            if not referenced_npi_values or (npis & referenced_npi_values):
                cohort["Practitioner"].append(rec)

    # Filter Organizations matching referenced IDs/identifiers
    for path in _find_resource_files(fhir_dir, "Organization"):
        for rec in _iter_ndjson(path):
            org_ids = {str(rec.get("id", ""))}
            for ident in rec.get("identifier") or []:
                if isinstance(ident, dict) and ident.get("value"):
                    org_ids.add(str(ident["value"]))
            if not referenced_org_ids or (org_ids & referenced_org_ids):
                cohort["Organization"].append(rec)

    # Filter Locations matching referenced IDs/identifiers
    for path in _find_resource_files(fhir_dir, "Location"):
        for rec in _iter_ndjson(path):
            loc_ids = {str(rec.get("id", ""))}
            for ident in rec.get("identifier") or []:
                if isinstance(ident, dict) and ident.get("value"):
                    loc_ids.add(str(ident["value"]))
            if not referenced_location_ids or (loc_ids & referenced_location_ids):
                cohort["Location"].append(rec)

    return cohort


def _sanitize_resource_for_hapi(resource: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow-cleaned copy of a FHIR resource so HAPI FHIR accepts it without
    failing on references to out-of-scope Synthea resource types (e.g., Claim, CareTeam).
    """
    rt = resource.get("resourceType")
    cleaned = dict(resource)
    if rt == "ExplanationOfBenefit":
        # Synthea EOB references Claim/<uuid> and CareTeam/Facility which are not in OMOP scope;
        # keep patient, billablePeriod, contained Coverage, and insurance intact.
        cleaned.pop("claim", None)
        cleaned.pop("careTeam", None)
        cleaned.pop("facility", None)
        cleaned.pop("provider", None)
        cleaned.pop("referral", None)
        if "item" in cleaned:
            cleaned["item"] = [
                {k: v for k, v in item.items() if k != "encounter"}
                for item in cleaned["item"]
                if isinstance(item, dict)
            ]
    elif rt == "MedicationRequest":
        cleaned.pop("requester", None)
        cleaned.pop("reasonReference", None)
    elif rt == "Condition":
        cleaned.pop("recorder", None)
        cleaned.pop("asserter", None)
    elif rt == "Procedure":
        cleaned.pop("location", None)
        cleaned.pop("reasonReference", None)
    elif rt == "Immunization":
        cleaned.pop("location", None)
    elif rt == "Observation":
        cleaned.pop("performer", None)
    elif rt == "Encounter":
        cleaned.pop("location", None)
        cleaned.pop("reasonReference", None)
    elif rt == "Location":
        cleaned.pop("managingOrganization", None)
    elif rt == "PractitionerRole":
        cleaned.pop("location", None)
    return cleaned


def build_transaction_bundles(
    resources: Sequence[dict[str, Any]],
    *,
    batch_size: int = 100,
    sanitize: bool = True,
) -> list[dict[str, Any]]:
    """Chunk FHIR resources into idempotent PUT transaction Bundles."""
    if batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")

    bundles: list[dict[str, Any]] = []
    for idx in range(0, len(resources), batch_size):
        chunk = resources[idx : idx + batch_size]
        entries: list[dict[str, Any]] = []
        for raw in chunk:
            res = _sanitize_resource_for_hapi(raw) if sanitize else raw
            rt = res["resourceType"]
            rid = res["id"]
            entries.append(
                {
                    "fullUrl": f"{rt}/{rid}",
                    "resource": res,
                    "request": {
                        "method": "PUT",
                        "url": f"{rt}/{rid}",
                    },
                }
            )
        bundles.append({"resourceType": "Bundle", "type": "transaction", "entry": entries})
    return bundles


def create_s3_client(cfg: S3Config) -> Any:
    """Create a boto3 S3 client configured for LocalStack or AWS."""
    kwargs: dict[str, Any] = {"region_name": cfg.region}
    if cfg.endpoint_url:
        kwargs["endpoint_url"] = cfg.endpoint_url
    if cfg.access_key_id and cfg.secret_access_key:
        kwargs["aws_access_key_id"] = cfg.access_key_id
        kwargs["aws_secret_access_key"] = cfg.secret_access_key
    return boto3.client("s3", **kwargs)


def ensure_bucket_exists(s3_client: Any, bucket: str, region: str) -> None:
    """Create the S3 bucket if absent (used for LocalStack idempotency)."""
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError:
        if region == "us-east-1":
            s3_client.create_bucket(Bucket=bucket)
        else:
            s3_client.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": region},
            )


def ingest_cohort_to_hapi(
    client: httpx.Client,
    hapi_base_url: str,
    cohort: dict[str, list[dict[str, Any]]],
    *,
    batch_size: int = 100,
) -> dict[str, int]:
    """Ingest cohort resources into HAPI FHIR in strict dependency order."""
    counts: dict[str, int] = {}
    base = hapi_base_url.rstrip("/")
    for resource_type in INGESTION_ORDER:
        items = cohort.get(resource_type, [])
        if not items:
            counts[resource_type] = 0
            continue
        bundles = build_transaction_bundles(items, batch_size=batch_size, sanitize=True)
        for bundle in bundles:
            resp = client.post(
                base,
                json=bundle,
                headers={
                    "Content-Type": "application/fhir+json",
                    "Accept": "application/fhir+json",
                },
                timeout=120.0,
            )
            if resp.status_code >= 400:
                raise RuntimeError(
                    f"HAPI FHIR transaction failed for {resource_type} "
                    f"(HTTP {resp.status_code}): {resp.text[:500]}"
                )
        counts[resource_type] = len(items)
    return counts


def trigger_and_download_hapi_export(
    client: httpx.Client,
    hapi_base_url: str,
    *,
    resource_types: Iterable[str] = EXPORT_RESOURCE_TYPES,
    poll_interval_seconds: float = 1.0,
    timeout_seconds: float = 180.0,
) -> dict[str, bytes]:
    """Run FHIR Bulk Data $export against HAPI FHIR and return NDJSON payloads per resourceType."""
    base = hapi_base_url.rstrip("/")
    types_param = ",".join(resource_types)
    kickoff = client.get(
        f"{base}/$export",
        params={"_type": types_param},
        headers={
            "Accept": "application/fhir+json",
            "Prefer": "respond-async",
        },
        timeout=60.0,
    )
    if kickoff.status_code != 202:
        raise RuntimeError(
            f"HAPI FHIR $export kickoff failed (HTTP {kickoff.status_code}): {kickoff.text[:500]}"
        )

    status_url = kickoff.headers.get("Content-Location") or kickoff.headers.get("content-location")
    if not status_url:
        raise RuntimeError("HAPI FHIR $export response missing Content-Location header")

    deadline = time.monotonic() + timeout_seconds
    manifest: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        poll = client.get(status_url, headers={"Accept": "application/json"}, timeout=60.0)
        if poll.status_code == 200:
            manifest = poll.json()
            break
        if poll.status_code != 202:
            raise RuntimeError(
                f"HAPI FHIR $export poll failed (HTTP {poll.status_code}): {poll.text[:500]}"
            )
        time.sleep(poll_interval_seconds)

    if manifest is None:
        raise TimeoutError(f"HAPI FHIR $export did not complete within {timeout_seconds}s")

    payloads: dict[str, list[bytes]] = {}
    for entry in manifest.get("output", []):
        rt = str(entry["type"])
        url = str(entry["url"])
        dl = client.get(url, timeout=120.0)
        dl.raise_for_status()
        payloads.setdefault(rt, []).append(dl.content)

    merged: dict[str, bytes] = {}
    for rt, chunks in payloads.items():
        normalized = [c if c.endswith(b"\n") else c + b"\n" for c in chunks if c]
        merged[rt] = b"".join(normalized)
    return merged


def upload_ndjson_payloads_to_s3(
    s3_client: Any,
    bucket: str,
    run_id: str,
    payloads: dict[str, bytes],
) -> list[str]:
    """Upload resource NDJSON payloads to s3://<bucket>/export/<run_id>/<ResourceType>.ndjson."""
    uploaded_keys: list[str] = []
    for resource_type, data in sorted(payloads.items()):
        if not data:
            continue
        key = f"export/{run_id}/{resource_type}.ndjson"
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentType="application/fhir+ndjson",
        )
        uploaded_keys.append(key)
    return uploaded_keys


def sync_local_fhir_direct_to_s3(
    fhir_dir: Path,
    s3_cfg: S3Config,
    run_id: str,
    *,
    s3_client: Any | None = None,
) -> list[str]:
    """Upload Synthea FHIR NDJSON files directly to LocalStack S3 under export/<run_id>/."""
    client = s3_client or create_s3_client(s3_cfg)
    ensure_bucket_exists(client, s3_cfg.healthlake_export_bucket, s3_cfg.region)

    ndjson_files = sorted(fhir_dir.glob("*.ndjson"))
    if not ndjson_files:
        raise FileNotFoundError(f"No .ndjson files found in {fhir_dir}")

    uploaded_keys: list[str] = []
    for path in ndjson_files:
        key = f"export/{run_id}/{path.name}"
        client.upload_file(str(path), s3_cfg.healthlake_export_bucket, key)
        uploaded_keys.append(key)
    return uploaded_keys


def run_local_hapi_export(
    fhir_dir: Path,
    hapi_cfg: HapiFhirConfig,
    s3_cfg: S3Config,
    run_id: str,
    *,
    max_patients: int = 25,
    batch_size: int = 100,
    http_client: httpx.Client | None = None,
    s3_client: Any | None = None,
) -> dict[str, Any]:
    """Ingest bounded cohort to HAPI FHIR, run $export, and upload NDJSONs to LocalStack S3."""
    cohort = select_bounded_cohort(fhir_dir, max_patients=max_patients)
    s3 = s3_client or create_s3_client(s3_cfg)
    ensure_bucket_exists(s3, s3_cfg.healthlake_export_bucket, s3_cfg.region)

    own_client = http_client is None
    client = http_client or httpx.Client()
    try:
        ingested = ingest_cohort_to_hapi(client, hapi_cfg.base_url, cohort, batch_size=batch_size)
        payloads = trigger_and_download_hapi_export(client, hapi_cfg.base_url)
    finally:
        if own_client:
            client.close()

    keys = upload_ndjson_payloads_to_s3(s3, s3_cfg.healthlake_export_bucket, run_id, payloads)
    return {
        "mode": "local",
        "run_id": run_id,
        "s3_prefix": f"s3://{s3_cfg.healthlake_export_bucket}/export/{run_id}/",
        "ingested_counts": ingested,
        "uploaded_keys": keys,
    }


def _poll_healthlake_job(
    describe_fn: Any,
    *,
    datastore_id: str,
    job_id: str,
    properties_key: str,
    poll_interval_seconds: float = 15.0,
    timeout_seconds: float = 1800.0,
) -> dict[str, Any]:
    """Poll an AWS HealthLake import or export job until COMPLETED (failing fast on errors)."""
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        resp = describe_fn(DatastoreId=datastore_id, JobId=job_id)
        props: dict[str, Any] = resp[properties_key]
        status = props.get("JobStatus")
        if status == "COMPLETED":
            return props
        if status in {"FAILED", "COMPLETED_WITH_ERRORS"}:
            raise RuntimeError(
                f"HealthLake job {job_id} ended with status {status}: {props.get('Message', '')}"
            )
        time.sleep(poll_interval_seconds)
    raise TimeoutError(f"HealthLake job {job_id} timed out after {timeout_seconds}s")


def run_aws_healthlake_import_export(
    fhir_dir: Path,
    aws_cfg: AwsHealthLakeConfig,
    run_id: str,
    *,
    s3_client: Any | None = None,
    healthlake_client: Any | None = None,
    poll_interval_seconds: float = 15.0,
    timeout_seconds: float = 1800.0,
) -> dict[str, Any]:
    """Upload NDJSON to raw-fhir S3, run HealthLake Import -> Export to healthlake-export S3."""
    if not aws_cfg.datastore_id or not aws_cfg.data_access_role_arn:
        raise ValueError("HEALTHLAKE_DATASTORE_ID and HEALTHLAKE_ROLE_ARN are required in aws mode")
    if not aws_cfg.raw_fhir_bucket or not aws_cfg.healthlake_export_bucket:
        raise ValueError("RAW_FHIR_BUCKET and HEALTHLAKE_EXPORT_BUCKET are required in aws mode")

    s3 = s3_client or boto3.client("s3", region_name=aws_cfg.region)
    hl = healthlake_client or boto3.client("healthlake", region_name=aws_cfg.region)

    ndjson_files = sorted(fhir_dir.glob("*.ndjson"))
    if not ndjson_files:
        raise FileNotFoundError(f"No .ndjson files found in {fhir_dir}")

    import_prefix = f"import/{run_id}/"
    for path in ndjson_files:
        s3.upload_file(str(path), aws_cfg.raw_fhir_bucket, f"{import_prefix}{path.name}")

    import_s3_uri = f"s3://{aws_cfg.raw_fhir_bucket}/{import_prefix}"
    import_resp = hl.start_fhir_import_job(
        JobName=f"import-{run_id}",
        InputDataConfig={"S3Uri": import_s3_uri},
        JobOutputDataConfig={
            "S3Configuration": {
                "S3Uri": f"s3://{aws_cfg.raw_fhir_bucket}/import-output/{run_id}/",
                "KmsKeyId": aws_cfg.kms_key_id,
            }
        },
        DatastoreId=aws_cfg.datastore_id,
        DataAccessRoleArn=aws_cfg.data_access_role_arn,
    )
    import_job_id = str(import_resp["JobId"])
    _poll_healthlake_job(
        hl.describe_fhir_import_job,
        datastore_id=aws_cfg.datastore_id,
        job_id=import_job_id,
        properties_key="ImportJobProperties",
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
    )

    export_s3_uri = f"s3://{aws_cfg.healthlake_export_bucket}/export/{run_id}/"
    export_resp = hl.start_fhir_export_job(
        JobName=f"export-{run_id}",
        OutputDataConfig={
            "S3Configuration": {
                "S3Uri": export_s3_uri,
                "KmsKeyId": aws_cfg.kms_key_id,
            }
        },
        DatastoreId=aws_cfg.datastore_id,
        DataAccessRoleArn=aws_cfg.data_access_role_arn,
    )
    export_job_id = str(export_resp["JobId"])
    _poll_healthlake_job(
        hl.describe_fhir_export_job,
        datastore_id=aws_cfg.datastore_id,
        job_id=export_job_id,
        properties_key="ExportJobProperties",
        poll_interval_seconds=poll_interval_seconds,
        timeout_seconds=timeout_seconds,
    )

    return {
        "mode": "aws",
        "run_id": run_id,
        "import_job_id": import_job_id,
        "export_job_id": export_job_id,
        "s3_prefix": export_s3_uri,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ingest FHIR R4 NDJSON into HAPI FHIR / AWS HealthLake and export to S3."
    )
    parser.add_argument("--mode", choices=("local", "aws"), default="local")
    parser.add_argument("--fhir-dir", type=Path, default=Path("data/synthea/fhir"))
    parser.add_argument("--run-id", default="latest")
    parser.add_argument("--max-patients", type=int, default=25)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument(
        "--direct-s3",
        action="store_true",
        help="Local mode only: upload FHIR NDJSON directly to LocalStack S3 bypassing HAPI FHIR.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.mode == "local":
        s3_cfg = S3Config.from_env(local=True)
        if args.direct_s3:
            keys = sync_local_fhir_direct_to_s3(args.fhir_dir, s3_cfg, args.run_id)
            result: dict[str, Any] = {
                "mode": "local-direct-s3",
                "run_id": args.run_id,
                "s3_prefix": f"s3://{s3_cfg.healthlake_export_bucket}/export/{args.run_id}/",
                "uploaded_keys": keys,
            }
        else:
            hapi_cfg = HapiFhirConfig.from_env()
            result = run_local_hapi_export(
                args.fhir_dir,
                hapi_cfg,
                s3_cfg,
                args.run_id,
                max_patients=args.max_patients,
                batch_size=args.batch_size,
            )
    else:
        aws_cfg = AwsHealthLakeConfig.from_env()
        result = run_aws_healthlake_import_export(args.fhir_dir, aws_cfg, args.run_id)

    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
