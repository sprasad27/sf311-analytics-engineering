#!/usr/bin/env python3
"""
Fetch SF 311 Cases from the DataSF Socrata Open Data API and land them,
untouched, as the raw/bronze layer for this project.

Dataset: 311 Cases (data.sfgov.org, dataset id vw6y-z8j6)
Docs:    https://dev.socrata.com/foundry/data.sfgov.org/vw6y-z8j6

Design notes (why it's built this way):
  - We pull a fixed historical window (2021-01-01 through 2023-12-31) on
    `requested_datetime`, the case's creation timestamp. That gives a
    stable, reproducible backfill window that straddles the April 2022
    supervisor district redistricting -- it won't shift if you re-run this
    script months from now.
  - We page through the API with $limit/$offset, ordered by
    service_request_id, because Socrata caps any single response at 50,000
    rows.
  - Each page is written to a local newline-delimited JSON file
    (data/raw/sf311_cases/) BEFORE anything touches DuckDB. That file *is*
    the bronze/raw landing zone: an untouched, replayable copy of exactly
    what the API returned -- the same role an S3/GCS raw bucket plays in a
    real pipeline. It also means we don't have to re-hit the API every time
    we want to rebuild dev.duckdb from scratch.
  - The JSON file is then loaded as-is into DuckDB's `raw` schema. No
    casting, renaming, or cleaning happens here -- that's Phase 5's job.
"""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import requests

# --- Config ---------------------------------------------------------------
API_BASE = "https://data.sfgov.org/resource/vw6y-z8j6.json"
APP_TOKEN = os.environ.get("SOCRATA_APP_TOKEN")  # optional; fine if unset

START_DATE = "2021-01-01T00:00:00"
END_DATE = "2024-01-01T00:00:00"  # exclusive

PAGE_SIZE = 50_000
REQUEST_TIMEOUT = 60
SLEEP_BETWEEN_PAGES = 0.5  # be a polite API citizen

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw" / "sf311_cases"
RAW_JSONL_PATH = RAW_DATA_DIR / "sf311_cases_2021_2023.jsonl"
DUCKDB_PATH = PROJECT_ROOT / "dev.duckdb"


def fetch_all_pages():
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    headers = {"X-App-Token": APP_TOKEN} if APP_TOKEN else {}

    offset = 0
    total_rows = 0
    started_at = datetime.now(timezone.utc)

    with open(RAW_JSONL_PATH, "w") as out_file:
        while True:
            params = {
                "$where": f"requested_datetime >= '{START_DATE}' AND requested_datetime < '{END_DATE}'",
                "$order": "service_request_id",
                "$limit": PAGE_SIZE,
                "$offset": offset,
            }
            resp = requests.get(API_BASE, params=params, headers=headers, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            page = resp.json()

            if not page:
                break

            for record in page:
                out_file.write(json.dumps(record) + "\n")

            total_rows += len(page)
            print(f"  fetched {total_rows:,} rows so far (offset {offset:,})")

            if len(page) < PAGE_SIZE:
                break

            offset += PAGE_SIZE
            time.sleep(SLEEP_BETWEEN_PAGES)

    elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
    print(f"Done: {total_rows:,} rows written to {RAW_JSONL_PATH} in {elapsed:.0f}s")
    return total_rows


def load_into_duckdb():
    con = duckdb.connect(str(DUCKDB_PATH))
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute(
        f"""
        CREATE OR REPLACE TABLE raw.raw_311_cases AS
        SELECT *, now() AS _loaded_at
        FROM read_json_auto('{RAW_JSONL_PATH}')
        """
    )
    row_count = con.execute("SELECT count(*) FROM raw.raw_311_cases").fetchone()[0]
    print(f"Loaded {row_count:,} rows into raw.raw_311_cases in {DUCKDB_PATH}")
    con.close()


if __name__ == "__main__":
    print(f"Fetching SF 311 cases: {START_DATE} -> {END_DATE}")
    fetch_all_pages()
    print("Loading into DuckDB raw schema...")
    load_into_duckdb()
