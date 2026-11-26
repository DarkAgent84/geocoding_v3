"""
Master Pipeline Orchestrator (main.py)
Unified CLI runner for the end-to-end Geocoding, LLM Rectification & Audit System.
"""
import sys
import time
import argparse
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).resolve().parent))

import config
import ingest
import geocoding_engine
import llm_rectification
import audit_distance
import export_reports

def run_status_check():
    """Validates configuration, credentials, paths, and database connectivity."""
    print("==================================================================")
    print("SYSTEM HEALTH & CONFIGURATION STATUS CHECK")
    print("==================================================================")
    print(f"Project Base Directory : {config.BASE_DIR}")
    print(f"Data Raw Directory     : {config.DATA_RAW_DIR} (Exists: {config.DATA_RAW_DIR.exists()})")
    print(f"Data Cache Directory   : {config.DATA_CACHE_DIR} (Exists: {config.DATA_CACHE_DIR.exists()})")
    print(f"Reports Directory      : {config.REPORTS_DIR} (Exists: {config.REPORTS_DIR.exists()})")
    print(f"SQL Directory          : {config.SQL_DIR} (Exists: {config.SQL_DIR.exists()})")
    print(f"Cache DB Exists        : {Path(config.SQLITE_CACHE_PATH).exists()}")
    print(f"19-Nov SOA Master CSV  : {Path(config.SOA_RAW_19NOV).exists()}")

    print("\nChecking PostgreSQL Database Connection...")
    try:
        conn = config.get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT version();")
        db_ver = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM v4.soa_table_v4;")
        v4_count = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM v3.soa_followup_client_data_v3_geocoded_with_distance;")
        v3_dist_count = cur.fetchone()[0]
        conn.close()
        print(f"  [SUCCESS] Connected to PostgreSQL on {config.DB_HOST} ({db_ver[:40]}...)")
        print(f"  v4.soa_table_v4 Row Count: {v4_count:,}")
        print(f"  124K Audit Table Count  : {v3_dist_count:,}")
    except Exception as e:
        print(f"  [ERROR] Database check failed: {e}")

    print("\nAPI Keys Configuration:")
    print(f"  Google Geocoding API Key : {'Configured' if config.GOOGLE_API_KEY else 'Missing'}")
    print(f"  Gemini Pro Key 1         : {'Configured' if config.GEMINI_PRO_KEY_1 else 'Missing'}")
    print(f"  Gemini Pro Key 2         : {'Configured' if config.GEMINI_PRO_KEY_2 else 'Missing'}")
    print("==================================================================\n")

def run_pipeline(phases):
    """Executes requested pipeline phases in sequence."""
    total_start = time.time()
    print("\n" + "="*70)
    print("STARTING END-TO-END AUDIT & GEOCODING PIPELINE")
    print("="*70)

    if "ingest" in phases:
        print("\n>>> Phase 1: Data Ingestion & DDL Execution")
        ingest.ingest_soa_v4(drop_existing=False)

    if "geocode" in phases:
        print("\n>>> Phase 2: Dual-Tier Cache Geocoding")
        geocoding_engine.run_cache_resolution()
        geocoding_engine.sync_cache_to_postgres()

    if "rectify" in phases:
        print("\n>>> Phase 3: LLM Address Rectification & Category Normalization")
        llm_rectification.normalize_categories()

    if "distance" in phases:
        print("\n>>> Phase 4: Geospatial Distance Calculation & 124K Audit Sync")
        audit_distance.sync_124k_audit_table()

    if "report" in phases:
        print("\n>>> Phase 5: Audit Reports & Spreadsheet Deliverables")
        export_reports.export_spelling_mistake_reports()

    print("\n" + "="*70)
    print(f"PIPELINE RUN COMPLETE in {time.time() - total_start:.2f} seconds!")
    print("="*70 + "\n")

def main():
    parser = argparse.ArgumentParser(
        description="Master Pipeline Orchestrator for Geocoding & Geofence Audit System"
    )
    parser.add_argument("--all", action="store_true", help="Execute the complete end-to-end pipeline")
    parser.add_argument(
        "--phase",
        choices=["ingest", "geocode", "rectify", "distance", "report"],
        help="Execute an individual pipeline phase"
    )
    parser.add_argument("--status", action="store_true", help="Run system health and configuration check")

    args = parser.parse_args()

    if args.status or len(sys.argv) == 1:
        run_status_check()
        if len(sys.argv) == 1:
            print("Tip: Run 'python src/main.py --help' or 'python src/main.py --all' to execute.")
        return

    if args.all:
        phases = ["ingest", "geocode", "rectify", "distance", "report"]
    elif args.phase:
        phases = [args.phase]
    else:
        phases = []

    run_pipeline(phases)

if __name__ == "__main__":
    main()
