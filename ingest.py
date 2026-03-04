"""
DoD Budget Data Ingestion: Local CSVs → Snowflake (FOUNDRY database)
One-time bulk load of CSV files into RAW tables.

Prerequisites:
  pip install snowflake-connector-python pandas python-dotenv

Environment variables (set in .env or shell):
  SNOWFLAKE_ACCOUNT      — e.g. 'TLTXFYN-YV03708'
  SNOWFLAKE_USER
  SNOWFLAKE_PASSWORD
  SNOWFLAKE_DATABASE     — default: 'FOUNDRY'
  SNOWFLAKE_WAREHOUSE    — default: 'LOAD_WH'
  SNOWFLAKE_ROLE         — default: 'ACCOUNTADMIN'
  CSV_DIR                — path to folder with downloaded CSVs

Usage:
  1. Set CSV_DIR to the folder where your downloaded CSVs live
  2. Set environment variables (or use .env file)
  3. Run: python ingest.py
"""

import re
import os
import logging
from pathlib import Path
from typing import Dict, List
from collections import defaultdict

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

# ─── Configuration ─────────────────────────────────────────────────────────

CSV_DIR = Path(os.environ.get("CSV_DIR", "/path/to/your/downloaded/csvs"))

SF_CONFIG = {
    "account":   os.environ["SNOWFLAKE_ACCOUNT"],
    "user":      os.environ["SNOWFLAKE_USER"],
    "password":  os.environ["SNOWFLAKE_PASSWORD"],
    "database":  os.environ.get("SNOWFLAKE_DATABASE", "FOUNDRY"),
    "schema":    "RAW",
    "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "LOAD_WH"),
    "role":      os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
}

# ─── Map CSV filenames → RAW table names ───────────────────────────────────

FILENAME_TO_TABLE: Dict[str, str] = {
    "p1":                       "RAW_P1",
    "p1_extracted_data":        "RAW_P1",
    "p5_extracted_data":        "RAW_P5",
    "p5a_structured_data":      "RAW_P5A",
    "p21_structured_data":      "RAW_P21",
    "p40_all_years":            "RAW_P40",
    "r2_structured_data":       "RAW_R2",
    "r2a_structured_data":      "RAW_R2A",
    "c1_extracted_data":        "RAW_C1",
    "dd1390_structured_data":   "RAW_DD1390",
    "dd1391_structured_data":   "RAW_DD1391",
    "bc02_structured_data":     "RAW_BC02",
    "bc04_structured_data":     "RAW_BC04",
}


def resolve_table_name(filename):
    stem = Path(filename).stem.lower()

    if stem in FILENAME_TO_TABLE:
        return FILENAME_TO_TABLE[stem]

    if "r2a" in stem or "r-2a" in stem:
        return "RAW_R2A"
    if "p1" in stem and "p10" not in stem and "p14" not in stem:
        return "RAW_P1"
    if "p5a" in stem:
        return "RAW_P5A"
    if "p5" in stem and "p5a" not in stem:
        return "RAW_P5"
    if "p21" in stem:
        return "RAW_P21"
    if "p40" in stem:
        return "RAW_P40"
    if "r2" in stem and "r2a" not in stem:
        return "RAW_R2"
    if "c1" in stem:
        return "RAW_C1"
    if "dd1390" in stem:
        return "RAW_DD1390"
    if "dd1391" in stem:
        return "RAW_DD1391"
    if "bc02" in stem:
        return "RAW_BC02"
    if "bc04" in stem:
        return "RAW_BC04"

    safe = stem.upper().replace("-", "_").replace(" ", "_").replace(".", "_")
    return "RAW_" + safe


# ─── Step 1: Discover local CSVs ──────────────────────────────────────────

def discover_local_csvs(csv_dir):
    files = []
    for csv_path in sorted(csv_dir.rglob("*.csv")):
        parent_folder = csv_path.parent.name
        grandparent = csv_path.parent.parent.name
        files.append({
            "local_path": str(csv_path),
            "filename": csv_path.name,
            "exhibit_folder": parent_folder,
            "appropriation_folder": grandparent,
        })

    log.info("Found %d CSV files in %s", len(files), csv_dir)
    for f in files:
        table = resolve_table_name(f["filename"])
        log.info("  %s -> %s", f["filename"], table)

    return files


# ─── Column normalization ─────────────────────────────────────────────────

def normalize_columns(df, table_name):
    """Normalize column names for Snowflake compatibility."""
    cleaned = []
    for c in df.columns:
        col = c.upper().strip()
        col = col.replace(" ", "_")
        col = col.replace("-", "_")
        col = col.replace(".", "_")
        col = col.replace("(", "")
        col = col.replace(")", "")
        col = col.replace("/", "_")
        col = col.replace("'", "")
        col = col.replace('"', "")
        col = col.replace(",", "")
        # Collapse multiple underscores into one
        col = re.sub("_+", "_", col)
        # Strip leading/trailing underscores
        col = col.strip("_")
        cleaned.append(col)

    df.columns = cleaned

    # DD-1391: CSV has "1_COMPONENT", "2_DATE" etc → DDL expects "COMPONENT_1", "DATE_2"
    if table_name == "RAW_DD1391":
        renames = {}
        for col in df.columns:
            parts = col.split("_", 1)
            if len(parts) == 2 and parts[0].isdigit():
                renames[col] = parts[1] + "_" + parts[0]
        if renames:
            df = df.rename(columns=renames)

    # R-2 and R-2A: CSV has "R_1_..." from "r-1_..." → DDL expects "R1_..."
    if table_name in ("RAW_R2", "RAW_R2A"):
        # Pass 1: R_1_ → R1_
        renames = {}
        for col in df.columns:
            if col.startswith("R_1_"):
                renames[col] = "R1" + col[3:]
        if renames:
            df = df.rename(columns=renames)
        # Pass 2: fix merged words (ELEMENTNUMBER → ELEMENT_NUMBER)
        renames2 = {}
        for col in df.columns:
            if "ELEMENTNUMBER" in col:
                renames2[col] = col.replace("ELEMENTNUMBER", "ELEMENT_NUMBER")
            if "ELEMENTNAME" in col:
                renames2[col] = col.replace("ELEMENTNAME", "ELEMENT_NAME")
        if renames2:
            df = df.rename(columns=renames2)

    return df


# ─── Step 2: Load into Snowflake RAW tables ────────────────────────────────

def load_to_snowflake(files):
    conn = snowflake.connector.connect(**SF_CONFIG)

    table_file_map = defaultdict(list)
    for f in files:
        table_name = resolve_table_name(f["filename"])
        table_file_map[table_name].append(f)

    log.info("Loading into %d distinct tables...", len(table_file_map))

    results = {"success": 0, "failed": 0, "skipped": 0}

    for table_name, file_group in table_file_map.items():
        log.info("")
        log.info("=" * 60)
        log.info("Table: FOUNDRY.RAW.%s (%d files)", table_name, len(file_group))
        log.info("=" * 60)

        for f in file_group:
            try:
                df = pd.read_csv(
                    f["local_path"],
                    dtype=str,
                    low_memory=False,
                    on_bad_lines="warn",
                )

                if df.empty:
                    log.warning("  [empty] %s", f["filename"])
                    results["skipped"] += 1
                    continue

                df = normalize_columns(df, table_name)

                # Add metadata
                df["_SOURCE_FILE"] = f["filename"]
                df["_LOAD_TIMESTAMP"] = pd.Timestamp.now().isoformat()

                success, nchunks, nrows, _ = write_pandas(
                    conn,
                    df,
                    table_name,
                    database="FOUNDRY",
                    schema="RAW",
                    auto_create_table=True,
                    overwrite=False,
                    quote_identifiers=False,
                )

                if success:
                    log.info("  OK %s -> %d rows (%d chunks)", f["filename"], nrows, nchunks)
                else:
                    log.error("  FAIL %s", f["filename"])

                results["success" if success else "failed"] += 1

            except Exception as e:
                log.error("  FAILED %s: %s", f["filename"], e)
                results["failed"] += 1

    conn.close()

    log.info("")
    log.info("-" * 60)
    log.info(
        "Load summary: %d succeeded, %d failed, %d skipped",
        results["success"], results["failed"], results["skipped"]
    )
    return results


# ─── Step 3: Verify staging tables ────────────────────────────────────────

def rebuild_staging():
    conn = snowflake.connector.connect(**SF_CONFIG)
    cur = conn.cursor()

    cur.execute("USE DATABASE FOUNDRY")
    cur.execute("USE WAREHOUSE LOAD_WH")

    staging_tables = [
        "STG_P1", "STG_P5", "STG_P5A", "STG_P21", "STG_P40",
        "STG_R2", "STG_R2A", "STG_C1",
        "STG_DD1390", "STG_DD1391",
        "STG_BC02", "STG_BC04",
    ]

    log.info("Verifying staging tables in FOUNDRY.DOD_BUDGET...")

    cur.execute("SHOW TABLES IN FOUNDRY.DOD_BUDGET")
    existing = set()
    for row in cur.fetchall():
        existing.add(row[1])

    for tbl in staging_tables:
        if tbl in existing:
            cur.execute("SELECT COUNT(*) FROM FOUNDRY.DOD_BUDGET." + tbl)
            count = cur.fetchone()[0]
            log.info("  OK %s: %d rows", tbl, count)
        else:
            log.warning("  MISSING %s - re-run the Layer 2 DOD_BUDGET SQL from the DDL", tbl)

    cur.close()
    conn.close()


# ─── Step 4: Validate analytics views ─────────────────────────────────────

def validate_analytics():
    conn = snowflake.connector.connect(**SF_CONFIG)
    cur = conn.cursor()

    cur.execute("USE DATABASE FOUNDRY")

    views = [
        "VW_PROCUREMENT_LINES",
        "VW_RDTE_PROGRAMS",
        "VW_R2_PLANNED_PROGRAMS",
        "VW_MILCON",
        "VW_BUDGET_SUMMARY",
        "VW_PROCUREMENT_COST_ELEMENTS",
        "VW_PRODUCTION_SCHEDULE",
    ]

    log.info("Validating analytics views...")

    for view in views:
        try:
            cur.execute("SELECT COUNT(*) FROM FOUNDRY.ANALYTICS." + view)
            count = cur.fetchone()[0]
            log.info("  OK %s: %d rows", view, count)
        except Exception as e:
            log.warning("  FAIL %s: %s", view, e)

    cur.close()
    conn.close()


# ─── Main ──────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if not CSV_DIR.exists():
        log.error("CSV directory not found: %s", CSV_DIR)
        log.error("Set CSV_DIR env var or update the CSV_DIR path in the script")
        exit(1)

    # Step 1: Find all local CSVs
    files = discover_local_csvs(CSV_DIR)

    if not files:
        log.error("No CSV files found. Check your CSV_DIR path.")
        exit(1)

    # Step 2: Load into Snowflake RAW tables
    results = load_to_snowflake(files)

    if results["failed"] > 0:
        log.warning("%d files failed to load - check errors above", results["failed"])

    # Step 3: Verify staging tables
    log.info("")
    log.info("=" * 60)
    log.info("RAW load complete. Now verifying DOD_BUDGET staging tables...")
    log.info("=" * 60)
    log.info("NOTE: If staging tables are empty or missing, re-run the")
    log.info("Layer 2 (DOD_BUDGET) section of the DDL SQL script, then re-run this.")
    rebuild_staging()

    # Step 4: Validate analytics views
    validate_analytics()

    log.info("")
    log.info("=" * 60)
    log.info("INGESTION COMPLETE")
    log.info("=" * 60)
    log.info("Next steps:")
    log.info("  1. If staging tables are empty, re-run Layer 2 SQL from the DDL")
    log.info("  2. Verify row counts look reasonable")
    log.info("  3. Test example queries from the DDL script")
    log.info("  4. Start building your TypeScript API routes")