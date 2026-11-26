"""
Unified Geocoding Engine and Cache Manager (geocoding_engine.py)
Handles dual-tier caching, address resolution, live API fallback, and Postgres cache sync.
"""
import os
import sys
import json
import time
import sqlite3
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import psycopg2
from psycopg2.extras import execute_batch

from config import (
    get_db_connection,
    SQLITE_CACHE_PATH,
    GOOGLE_API_KEY
)

# Set geocoding engine policies
os.environ["GEO_SPELLING_POLICY"] = "FLAG"
os.environ["GEO_SPELLING_UNCERTAIN_POLICY"] = "FLAG"

from geocode_soa_3_addresses_complete import (
    ApiClient,
    DiskCache,
    derive_coordinates_with_confidence,
    sanitize_address,
    geofence_for_score
)

def normalize_score_category(score, cat_raw, spelling_err=False):
    """Categorizes confidence score into standard reporting buckets."""
    score_int = int(score) if score is not None else 0
    cat_upper = str(cat_raw or "").upper()

    if score_int >= 100 or "EXACT" in cat_upper:
        return "EXACT_MATCH"
    elif score_int >= 90 or "POI" in cat_upper:
        return "POI_MATCH"
    elif spelling_err:
        return "SPELLING_MISTAKE"
    elif score_int >= 60 or any(k in cat_upper for k in ("SYNONYM", "VALID", "LANDMARK", "STREET", "PARTIAL")):
        return "SYNONYM_LOW_SCORE"
    elif score_int >= 21 or "SPELL" in cat_upper:
        return "SPELLING_MISTAKE"
    elif score_int >= 11 or "PIN" in cat_upper:
        return "DOUBLE_PINCODE"
    else:
        return "INCOMPLETE_ADDRESS"

def sync_cache_to_postgres():
    """Syncs records from local SQLite api_cache to PostgreSQL v3.geocode_cache."""
    print("\n--- Synchronizing SQLite Cache to PostgreSQL v3.geocode_cache ---")
    if not os.path.exists(SQLITE_CACHE_PATH):
        print(f"Error: {SQLITE_CACHE_PATH} not found!")
        return

    s_conn = sqlite3.connect(SQLITE_CACHE_PATH)
    s_cur = s_conn.cursor()
    s_cur.execute("SELECT key, response, saved_at FROM api_cache")
    sqlite_rows = s_cur.fetchall()
    s_conn.close()
    print(f"Loaded {len(sqlite_rows)} records from local SQLite cache.")

    clean_records = []
    for key, resp_text, saved_at in sqlite_rows:
        if key and resp_text:
            try:
                json.loads(resp_text)
                clean_records.append((key, resp_text, saved_at))
            except Exception:
                continue

    p_conn = get_db_connection()
    p_cur = p_conn.cursor()
    upsert_sql = """
        INSERT INTO v3.geocode_cache (key, response, saved_at)
        VALUES (%s, %s, %s)
        ON CONFLICT (key) DO UPDATE 
        SET response = EXCLUDED.response,
            saved_at = EXCLUDED.saved_at
        WHERE v3.geocode_cache.saved_at IS NULL 
           OR EXCLUDED.saved_at > v3.geocode_cache.saved_at;
    """
    execute_batch(p_cur, upsert_sql, clean_records, page_size=2000)
    p_conn.commit()
    p_conn.close()
    print("PostgreSQL central cache successfully synchronized.")

def run_cache_resolution(target_table="v3.soa_followup_client_data_geocoded_v3"):
    """Runs batch cache geocoding across target table using SQLite cache."""
    print(f"\n--- Running Full Cache Resolution on {target_table} ---")
    if not os.path.exists(SQLITE_CACHE_PATH):
        print(f"Error: {SQLITE_CACHE_PATH} not found!")
        return

    print("Loading local SQLite cache into memory...")
    s_conn = sqlite3.connect(SQLITE_CACHE_PATH)
    s_cur = s_conn.cursor()
    s_cur.execute("SELECT key, response FROM api_cache")
    cache_dict = dict(s_cur.fetchall())
    s_conn.close()
    print(f"Loaded {len(cache_dict)} cached addresses into memory.")

    class DictCache:
        def __init__(self, d): self.d = d
        def get(self, key): return self.d.get(key)

    client = ApiClient(api_key="DUMMY_KEY_CACHE_ONLY", cache=DictCache(cache_dict), max_qps=1000)

    p_conn = get_db_connection()
    p_cur = p_conn.cursor()
    p_cur.execute(f"""
        SELECT 
            loan_number,
            soa_current_address,
            soa_employment_address,
            soa_property_address
        FROM {target_table};
    """)
    rows = p_cur.fetchall()
    print(f"Resolving coordinates for {len(rows)} loans...")

    update_records = []
    stats = Counter()

    for idx, (loan_no, c_addr, e_addr, p_addr) in enumerate(rows, 1):
        def geocode_addr(addr):
            if not addr or not addr.strip():
                return None, None, None, "INCOMPLETE_ADDRESS"
            c_lat, c_lng, score, cat, raw_resp, _ = derive_coordinates_with_confidence(
                addr, client, policy="FLAG", uncertain_policy="FLAG"
            )
            latlong = f"{c_lat},{c_lng}" if c_lat and c_lng else None
            is_spell = ("SPELL" in str(cat or "").upper())
            norm_cat = normalize_score_category(score, cat, is_spell)
            if not latlong and norm_cat not in ("SPELLING_MISTAKE", "DOUBLE_PINCODE", "INCOMPLETE_ADDRESS"):
                norm_cat = "CACHE_MISS"
            return latlong, score, None, norm_cat

        c_ll, c_sc, _, c_cat = geocode_addr(c_addr)
        e_ll, e_sc, _, e_cat = geocode_addr(e_addr)
        p_ll, p_sc, _, p_cat = geocode_addr(p_addr)

        stats[c_cat] += 1
        stats[e_cat] += 1
        stats[p_cat] += 1

        update_records.append((
            c_ll, c_sc, c_cat,
            e_ll, e_sc, e_cat,
            p_ll, p_sc, p_cat,
            loan_no
        ))

    update_sql = f"""
        UPDATE {target_table}
        SET
            current_address_lat_long = %s,
            current_address_confidence_score = %s,
            current_address_score_category = %s,
            employment_address_lat_long = %s,
            employment_address_confidence_score = %s,
            employment_address_score_category = %s,
            property_address_lat_long = %s,
            property_confidence_score = %s,
            property_score_category = %s
        WHERE loan_number = %s;
    """
    execute_batch(p_cur, update_sql, update_records, page_size=2000)
    p_conn.commit()
    p_conn.close()
    print(f"Cache resolution complete! Category distribution: {dict(stats)}")

def main():
    parser = argparse.ArgumentParser(description="Unified Geocoding Engine")
    parser.add_argument("--mode", choices=["cache", "sync-cache", "all"], default="cache",
                        help="Action to perform (default: cache)")
    args = parser.parse_args()

    if args.mode in ("cache", "all"):
        run_cache_resolution()
    if args.mode in ("sync-cache", "all"):
        sync_cache_to_postgres()

if __name__ == "__main__":
    main()
