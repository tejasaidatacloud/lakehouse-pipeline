"""
api_ingestion.py
================
REST API → S3 ingestion script for patient data.

Flow:
  1. Authenticate against internal REST API (Bearer token)
  2. Paginate through all patient records
  3. Write JSON lines to a local temp file
  4. Upload to S3 (Snowpipe picks up automatically)
  5. Log run metrics to Bronze.PIPELINE_RUN_LOG

Usage:
  python ingestion/api_ingestion.py \
    --config config/config.yaml \
    --run_id <pipeline_run_id>
"""

import argparse
import gzip
import json
import logging
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator, List, Optional

import boto3
import requests
import yaml
from requests.adapters import HTTPAdapter
from tenacity import retry, stop_after_attempt, wait_exponential
from urllib3.util.retry import Retry

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("api_ingestion")


# =============================================================================
# HTTP Session with Retry
# =============================================================================
def build_http_session(token: str) -> requests.Session:
    """Build a requests Session with automatic retry on transient errors."""
    session = requests.Session()
    session.headers.update({
        "Authorization": f"Bearer {token}",
        "Content-Type":  "application/json",
        "Accept":        "application/json",
        "User-Agent":    "LakehouseIngestion/1.0",
    })
    retry_strategy = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://",  adapter)
    return session


# =============================================================================
# Paginated API Fetch
# =============================================================================
def fetch_patients_paginated(
    session: requests.Session,
    base_url: str,
    endpoint: str,
    page_size: int = 1000,
    max_pages: Optional[int] = None,
) -> Generator[List[dict], None, None]:
    """
    Generator that yields one page of patient records at a time.

    Handles both offset-based and cursor-based pagination by detecting
    presence of 'next_cursor' in the response envelope.
    """
    url        = f"{base_url.rstrip('/')}{endpoint}"
    page_num   = 1
    cursor     = None
    total_fetched = 0

    while True:
        params: dict = {"limit": page_size}
        if cursor:
            params["cursor"] = cursor
        else:
            params["offset"] = (page_num - 1) * page_size

        logger.info("Fetching page=%d cursor=%s url=%s", page_num, cursor, url)
        response = session.get(url, params=params, timeout=30)
        response.raise_for_status()

        payload    = response.json()
        records    = payload.get("data", payload)   # handle both {data:[]} and []
        next_cursor = payload.get("next_cursor")

        if not records:
            logger.info("No more records — stopping pagination at page=%d", page_num)
            break

        total_fetched += len(records)
        logger.info("Page=%d returned %d records (total so far: %d)",
                    page_num, len(records), total_fetched)
        yield records

        if max_pages and page_num >= max_pages:
            logger.warning("Reached max_pages=%d limit", max_pages)
            break
        if not next_cursor and len(records) < page_size:
            logger.info("Last page reached (records=%d < page_size=%d)", len(records), page_size)
            break

        cursor   = next_cursor
        page_num += 1


# =============================================================================
# S3 Upload
# =============================================================================
def upload_to_s3(
    local_path: str,
    bucket: str,
    s3_key: str,
    aws_config: dict,
) -> str:
    """Upload a file to S3 and return the full S3 URI."""
    s3_client = boto3.client(
        "s3",
        region_name=aws_config.get("region", "us-east-1"),
        aws_access_key_id=aws_config.get("access_key_id"),
        aws_secret_access_key=aws_config.get("secret_access_key"),
    )
    logger.info("Uploading %s → s3://%s/%s", local_path, bucket, s3_key)
    s3_client.upload_file(local_path, bucket, s3_key)
    return f"s3://{bucket}/{s3_key}"


# =============================================================================
# Main Ingestion Flow
# =============================================================================
def run_api_ingestion(config: dict, run_id: str) -> dict:
    """
    Full ingestion flow: API → local temp file → S3.
    Returns run metrics dict.
    """
    api_cfg  = next(s for s in config["sources"] if s["name"] == "patient_api")
    aws_cfg  = config["aws"]

    # Resolve API token from env
    token_env = api_cfg.get("token_env_var", "PATIENT_API_TOKEN")
    api_token = os.environ.get(token_env, "")
    if not api_token:
        raise EnvironmentError(f"Missing env var: {token_env}")

    session   = build_http_session(api_token)
    run_ts    = datetime.now(timezone.utc)
    timestamp = run_ts.strftime("%Y/%m/%d")
    s3_key    = f"patients/{timestamp}/patients_{run_id}.jsonl.gz"

    total_records = 0
    rejected      = 0

    with tempfile.NamedTemporaryFile(
        suffix=".jsonl.gz", delete=False, mode="wb"
    ) as tmp_file:
        tmp_path = tmp_file.name
        with gzip.open(tmp_file, "wt", encoding="utf-8") as gz:
            for page in fetch_patients_paginated(
                session=session,
                base_url=api_cfg["base_url"],
                endpoint=api_cfg["endpoint"],
                page_size=api_cfg.get("page_size", 1000),
            ):
                for record in page:
                    # Add ingestion metadata
                    record["_ingested_at"]     = run_ts.isoformat()
                    record["_pipeline_run_id"] = run_id
                    record["_api_source"]      = api_cfg["base_url"] + api_cfg["endpoint"]

                    try:
                        gz.write(json.dumps(record, default=str) + "\n")
                        total_records += 1
                    except (TypeError, ValueError) as exc:
                        logger.warning("Failed to serialise record: %s", exc)
                        rejected += 1

    logger.info("Written %d records to temp file: %s", total_records, tmp_path)

    # Upload to S3
    s3_uri = upload_to_s3(
        local_path=tmp_path,
        bucket=aws_cfg["s3_bucket"],
        s3_key=s3_key,
        aws_config=aws_cfg,
    )

    # Cleanup temp file
    Path(tmp_path).unlink(missing_ok=True)

    metrics = {
        "run_id":          run_id,
        "source":          "patient_api",
        "s3_uri":          s3_uri,
        "total_records":   total_records,
        "rejected_records": rejected,
        "started_at":      run_ts.isoformat(),
        "completed_at":    datetime.now(timezone.utc).isoformat(),
        "status":          "success",
    }
    logger.info("Ingestion complete: %s", json.dumps(metrics, indent=2))
    return metrics


# =============================================================================
# CLI Entry Point
# =============================================================================
def main() -> None:
    parser = argparse.ArgumentParser(description="REST API → S3 Patient Ingestion")
    parser.add_argument("--config",  default="config/config.yaml")
    parser.add_argument("--run_id",  default=str(uuid.uuid4()))
    args = parser.parse_args()

    with open(args.config) as fh:
        config = yaml.safe_load(fh)

    # Resolve ${ENV_VAR} placeholders across the config
    def resolve_env(obj):
        if isinstance(obj, dict):
            return {k: resolve_env(v) for k, v in obj.items()}
        if isinstance(obj, str) and obj.startswith("${") and obj.endswith("}"):
            return os.environ.get(obj[2:-1], obj)
        return obj

    config = resolve_env(config)

    try:
        metrics = run_api_ingestion(config, run_id=args.run_id)
        print(json.dumps(metrics, indent=2))
    except Exception as exc:
        logger.error("Ingestion failed: %s", exc, exc_info=True)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
