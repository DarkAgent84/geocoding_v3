"""
Complete Cache-Only Geocoding Pipeline for All 17,716 Loans
Uses PostgreSQL v3.geocode_cache (plus v2.geocode_cache fallback) in-memory.
Makes STRICTLY ZERO Google API calls (cache_only=True).
Updates:
  1. v3.soa_followup_client_data_geocoded_v3 (17,716 loans)
  2. v3.soa_followup_client_data_v3_geocoded_with_distance (124,167 followup rows)
"""

import os
import sys

# Ensure Stage 3 passes suspected spelling mistakes through to geocoding
os.environ["GEO_SPELLING_POLICY"] = "FLAG"
os.environ["GEO_SPELLING_UNCERTAIN_POLICY"] = "FLAG"

import json
import time
from collections import Counter
import psycopg2
from psycopg2.extras import execute_batch
from dotenv import load_dotenv

# Ensure local imports work
import config

from geocode_soa_3_addresses_complete import (
    ApiClient,
    derive_coordinates_with_confidence,
    sanitize_address,
    geofence_for_score
)

class DictCache:
    """Ultra-fast in-memory cache wrapper matching DiskCache/PostgresCache get() interface."""
    def __init__(self, d):
        self.d = d
    def get(self, key):
        val = self.d.get(key)
        if val is None:
            return None
        if isinstance(val, (dict, list)):
            return val
        try:
            return json.loads(val)
        except Exception:
            return None

def normalize_score_category(score, cat_raw, spelling_err=False):
    """Enforces standardized score categories. Spelling mistakes pass through with coordinates."""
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

def main():
    start_total = time.time()
    print("==================================================================")
    print("STARTING COMPLETE CACHE-ONLY GEOCODING RUN (17,716 LOANS)")
    print("Zero Google API Calls Guaranteed (cache_only=True)")
    print("==================================================================")

    p_conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT', 5432),
        database=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    p_cur = p_conn.cursor()

    # -----------------------------------------------------------------------
    # Step 1: Create Backup Table for Safety
    # -----------------------------------------------------------------------
    backup_table = "v3.soa_followup_client_data_geocoded_v3_bk_17112026"
    print(f"\n1. Ensuring backup table {backup_table} exists...")
    p_cur.execute(f"CREATE TABLE IF NOT EXISTS {backup_table} AS TABLE v3.soa_followup_client_data_geocoded_v3;")
    p_conn.commit()
    print("Backup verified.")

    # -----------------------------------------------------------------------
    # Step 2: Load All Cache Entries into In-Memory Dictionary
    # -----------------------------------------------------------------------
    print("\n2. Loading cached responses into memory...")
    p_cur.execute("SELECT key, response FROM v3.geocode_cache;")
    cache_dict = dict(p_cur.fetchall())
    print(f"Loaded {len(cache_dict):,} keys from v3.geocode_cache.")

    # Supplement with any keys from v2.geocode_cache
    p_cur.execute("SELECT key, response FROM v2.geocode_cache WHERE key NOT IN (SELECT key FROM v3.geocode_cache);")
    v2_rows = p_cur.fetchall()
    for k, v in v2_rows:
        cache_dict[k] = v
    print(f"Added {len(v2_rows):,} extra keys from v2.geocode_cache. Total in-memory cache: {len(cache_dict):,} keys.")

    cache = DictCache(cache_dict)
    client = ApiClient(api_key=None, cache=cache, cache_only=True)

    # -----------------------------------------------------------------------
    # Step 3: Fetch All 17,716 Loan Records
    # -----------------------------------------------------------------------
    print("\n3. Fetching all 17,716 loans from v3.soa_followup_client_data_geocoded_v3...")
    fetch_sql = """
        SELECT 
            loan_number,
            -- Current Address
            soa_current_original_address,
            soa_current_normalized_address,
            soa_current_latitude,
            soa_current_longitude,
            soa_current_confidence_score,
            soa_current_score_category,
            soa_current_geocode_status,
            soa_current_geocode_formatted_address,
            soa_current_remarks,
            -- Employment Address
            soa_employment_original_address,
            soa_employment_normalized_address,
            soa_employment_latitude,
            soa_employment_longitude,
            soa_employment_confidence_score,
            soa_employment_score_category,
            soa_employment_geocode_status,
            soa_employment_geocode_formatted_address,
            soa_employment_remarks,
            -- Property Address
            soa_property_original_address,
            soa_property_normalized_address,
            soa_property_latitude,
            soa_property_longitude,
            soa_property_confidence_score,
            soa_property_score_category,
            soa_property_geocode_status,
            soa_property_geocode_formatted_address,
            soa_property_remarks
        FROM v3.soa_followup_client_data_geocoded_v3
        ORDER BY loan_number;
    """
    p_cur.execute(fetch_sql)
    all_loans = p_cur.fetchall()
    total_loans = len(all_loans)
    print(f"Fetched {total_loans:,} loans to evaluate.")

    # -----------------------------------------------------------------------
    # Step 4: Run Geocoding Derivation
    # -----------------------------------------------------------------------
    print("\n4. Evaluating geocoding derivation in memory...")
    stats = {
        'current': Counter(),
        'employment': Counter(),
        'property': Counter()
    }

    update_records = []
    newly_geocoded_count = 0
    cache_preserved_count = 0

    def process_address(raw_addr, norm_addr, exist_lat, exist_lng, exist_score, exist_cat, exist_stat, exist_fmt, exist_rem, addr_type):
        nonlocal newly_geocoded_count, cache_preserved_count
        
        # Determine best input string: prefer rectified/normalized if present and clean
        target_addr = norm_addr if (norm_addr and str(norm_addr).strip() and str(norm_addr).strip() != str(raw_addr).strip()) else raw_addr

        if not target_addr or not str(target_addr).strip():
            stats[addr_type]['EMPTY'] += 1
            return {
                'lat': None, 'lng': None, 'score': 0, 'category': 'INCOMPLETE_ADDRESS',
                'status': 'EMPTY', 'formatted': '', 'loc_type': '', 'remarks': 'Empty address',
                'pincode_list': '', 'pincode_count': 0, 'spelling_err': False
            }

        san, _ = sanitize_address(str(target_addr))
        if not san:
            stats[addr_type]['INCOMPLETE_ADDRESS'] += 1
            return {
                'lat': None, 'lng': None, 'score': 0, 'category': 'INCOMPLETE_ADDRESS',
                'status': 'INCOMPLETE', 'formatted': '', 'loc_type': '', 'remarks': 'Sanitized to empty',
                'pincode_list': '', 'pincode_count': 0, 'spelling_err': False
            }

        try:
            res = derive_coordinates_with_confidence(san, client=client, no_api=False)
            lat = res.get('lat')
            lng = res.get('lng')
            score = res.get('confidence_score', 0)
            spelling_err = bool(res.get('spelling_error_detected'))
            cat = normalize_score_category(score, res.get('category'), spelling_err=spelling_err)
            stat = res.get('status', 'OK')
            fmt = res.get('formatted_address') or res.get('geocode_formatted_address') or ''
            loc_type = res.get('location_type', '')
            rem = res.get('remarks') or res.get('derivation_type', '')
            pins = res.get('pins') or []
            pin_str = ", ".join(sorted(pins)) if isinstance(pins, (list, set)) else str(pins)
            pin_cnt = len(pins) if isinstance(pins, (list, set)) else (1 if pin_str else 0)

            if exist_lat is None and lat is not None:
                newly_geocoded_count += 1

            stats[addr_type][cat] += 1
            return {
                'lat': lat, 'lng': lng, 'score': score, 'category': cat,
                'status': stat, 'formatted': fmt, 'loc_type': loc_type, 'remarks': rem,
                'pincode_list': pin_str, 'pincode_count': pin_cnt, 'spelling_err': spelling_err
            }

        except Exception as e:
            # Cache miss or unhandled: If database ALREADY had valid coordinates, preserve them!
            if exist_lat is not None and exist_lng is not None:
                cache_preserved_count += 1
                cat = normalize_score_category(exist_score, exist_cat)
                stats[addr_type][cat] += 1
                return {
                    'lat': exist_lat, 'lng': exist_lng, 'score': exist_score, 'category': cat,
                    'status': exist_stat or 'OK', 'formatted': exist_fmt or '', 'loc_type': '', 'remarks': exist_rem or 'Preserved from prior geocoding',
                    'pincode_list': '', 'pincode_count': 0, 'spelling_err': False
                }
            else:
                stats[addr_type]['CACHE_MISS'] += 1
                return {
                    'lat': None, 'lng': None, 'score': 0, 'category': 'CACHE_MISS',
                    'status': 'CACHE_MISS', 'formatted': '', 'loc_type': '', 'remarks': 'Cache miss (no prior coords)',
                    'pincode_list': '', 'pincode_count': 0, 'spelling_err': False
                }

    for row in all_loans:
        (
            loan_no,
            c_raw, c_norm, c_lat, c_lng, c_score, c_cat, c_stat, c_fmt, c_rem,
            e_raw, e_norm, e_lat, e_lng, e_score, e_cat, e_stat, e_fmt, e_rem,
            p_raw, p_norm, p_lat, p_lng, p_score, p_cat, p_stat, p_fmt, p_rem
        ) = row

        c_res = process_address(c_raw, c_norm, c_lat, c_lng, c_score, c_cat, c_stat, c_fmt, c_rem, 'current')
        e_res = process_address(e_raw, e_norm, e_lat, e_lng, e_score, e_cat, e_stat, e_fmt, e_rem, 'employment')
        p_res = process_address(p_raw, p_norm, p_lat, p_lng, p_score, p_cat, p_stat, p_fmt, p_rem, 'property')

        update_records.append((
            # Current
            c_res['score'], c_res['category'], c_res['category'], c_res['lat'], c_res['lng'],
            c_res['status'], c_res['formatted'], c_res['remarks'], c_res['spelling_err'],
            geofence_for_score(c_res['score']),
            # Employment
            e_res['score'], e_res['category'], e_res['category'], e_res['lat'], e_res['lng'],
            e_res['status'], e_res['formatted'], e_res['remarks'], e_res['spelling_err'],
            geofence_for_score(e_res['score']),
            # Property
            p_res['score'], p_res['category'], p_res['category'], p_res['lat'], p_res['lng'],
            p_res['status'], p_res['formatted'], p_res['remarks'], p_res['spelling_err'],
            geofence_for_score(p_res['score']),
            # Loan No (WHERE key)
            loan_no
        ))

    print(f"Evaluation complete! Newly geocoded addresses: {newly_geocoded_count:,} | Existing geocodes preserved: {cache_preserved_count:,}")

    # -----------------------------------------------------------------------
    # Step 5: Batch Update v3.soa_followup_client_data_geocoded_v3
    # -----------------------------------------------------------------------
    print(f"\n5. Batch updating {total_loans:,} rows in v3.soa_followup_client_data_geocoded_v3...")
    update_geocoded_v3_sql = """
        UPDATE v3.soa_followup_client_data_geocoded_v3
        SET
            -- Current Address
            soa_current_confidence_score = %s,
            soa_current_score_category = %s,
            soa_current_match_classification = %s,
            soa_current_latitude = %s,
            soa_current_longitude = %s,
            soa_current_geocode_status = %s,
            soa_current_geocode_formatted_address = %s,
            soa_current_remarks = %s,
            soa_current_spelling_error_detected = %s,
            soa_current_recommended_geofence_radius_m = %s,
            -- Employment Address
            soa_employment_confidence_score = %s,
            soa_employment_score_category = %s,
            soa_employment_match_classification = %s,
            soa_employment_latitude = %s,
            soa_employment_longitude = %s,
            soa_employment_geocode_status = %s,
            soa_employment_geocode_formatted_address = %s,
            soa_employment_remarks = %s,
            soa_employment_spelling_error_detected = %s,
            soa_employment_recommended_geofence_radius_m = %s,
            -- Property Address
            soa_property_confidence_score = %s,
            soa_property_score_category = %s,
            soa_property_match_classification = %s,
            soa_property_latitude = %s,
            soa_property_longitude = %s,
            soa_property_geocode_status = %s,
            soa_property_geocode_formatted_address = %s,
            soa_property_remarks = %s,
            soa_property_spelling_error_detected = %s,
            soa_property_recommended_geofence_radius_m = %s,
            processed_at = CURRENT_TIMESTAMP
        WHERE loan_number = %s;
    """

    batch_size = 500
    for i in range(0, total_loans, batch_size):
        chunk = update_records[i:i + batch_size]
        execute_batch(p_cur, update_geocoded_v3_sql, chunk, page_size=len(chunk))
        p_conn.commit()
        done = min(i + batch_size, total_loans)
        print(f"Updated {done:,}/{total_loans:,} loans ({(done/total_loans)*100:.1f}%)...")

    # -----------------------------------------------------------------------
    # Step 6: Synchronize v3.soa_followup_client_data_v3_geocoded_with_distance
    # -----------------------------------------------------------------------
    print("\n6. Synchronizing v3.soa_followup_client_data_v3_geocoded_with_distance and recalculating distances...")
    sync_prod_sql = """
        UPDATE v3.soa_followup_client_data_v3_geocoded_with_distance AS main
        SET
            current_address = COALESCE(g.soa_current_normalized_address, main.current_address),
            current_address_lat_long = CASE 
                WHEN g.soa_current_latitude IS NOT NULL AND g.soa_current_longitude IS NOT NULL 
                THEN g.soa_current_latitude || ',' || g.soa_current_longitude 
                ELSE NULL END,
            current_address_confidence_score = g.soa_current_confidence_score,
            current_address_score_category = g.soa_current_score_category,
            current_remarks = g.soa_current_remarks,
            current_followup_distance_km = CASE 
                WHEN g.soa_current_latitude IS NOT NULL AND g.soa_current_longitude IS NOT NULL 
                     AND main.follow_current_lat IS NOT NULL AND main.follow_current_long IS NOT NULL
                THEN ROUND((
                    (2 * 6371000 * asin(sqrt(
                        power(sin(radians(g.soa_current_latitude - main.follow_current_lat) / 2), 2) +
                        cos(radians(main.follow_current_lat)) * cos(radians(g.soa_current_latitude)) *
                        power(sin(radians(g.soa_current_longitude - main.follow_current_long) / 2), 2)
                    ))) / 1000.0
                )::numeric, 2)
                ELSE NULL
            END,

            employment_address = COALESCE(g.soa_employment_normalized_address, main.employment_address),
            employment_address_lat_long = CASE 
                WHEN g.soa_employment_latitude IS NOT NULL AND g.soa_employment_longitude IS NOT NULL 
                THEN g.soa_employment_latitude || ',' || g.soa_employment_longitude 
                ELSE NULL END,
            employment_address_confidence_score = g.soa_employment_confidence_score,
            employment_address_score_category = g.soa_employment_score_category,
            employment_remarks = g.soa_employment_remarks,
            employment_followup_distance_km = CASE 
                WHEN g.soa_employment_latitude IS NOT NULL AND g.soa_employment_longitude IS NOT NULL 
                     AND main.follow_current_lat IS NOT NULL AND main.follow_current_long IS NOT NULL
                THEN ROUND((
                    (2 * 6371000 * asin(sqrt(
                        power(sin(radians(g.soa_employment_latitude - main.follow_current_lat) / 2), 2) +
                        cos(radians(main.follow_current_lat)) * cos(radians(g.soa_employment_latitude)) *
                        power(sin(radians(g.soa_employment_longitude - main.follow_current_long) / 2), 2)
                    ))) / 1000.0
                )::numeric, 2)
                ELSE NULL
            END,

            property_address = COALESCE(g.soa_property_normalized_address, main.property_address),
            property_address_lat_long = CASE 
                WHEN g.soa_property_latitude IS NOT NULL AND g.soa_property_longitude IS NOT NULL 
                THEN g.soa_property_latitude || ',' || g.soa_property_longitude 
                ELSE NULL END,
            property_confidence_score = g.soa_property_confidence_score,
            property_score_category = g.soa_property_score_category,
            property_remarks = g.soa_property_remarks,
            property_followup_distance_km = CASE 
                WHEN g.soa_property_latitude IS NOT NULL AND g.soa_property_longitude IS NOT NULL 
                     AND main.follow_current_lat IS NOT NULL AND main.follow_current_long IS NOT NULL
                THEN ROUND((
                    (2 * 6371000 * asin(sqrt(
                        power(sin(radians(g.soa_property_latitude - main.follow_current_lat) / 2), 2) +
                        cos(radians(main.follow_current_lat)) * cos(radians(g.soa_property_latitude)) *
                        power(sin(radians(g.soa_property_longitude - main.follow_current_long) / 2), 2)
                    ))) / 1000.0
                )::numeric, 2)
                ELSE NULL
            END
        FROM v3.soa_followup_client_data_geocoded_v3 AS g
        WHERE main.soa_loan_number = g.loan_number;
    """
    p_cur.execute(sync_prod_sql)
    prod_updated = p_cur.rowcount
    p_conn.commit()
    print(f"Synchronized production followup rows: {prod_updated:,}")

    # -----------------------------------------------------------------------
    # Step 7: Final Summary Counts
    # -----------------------------------------------------------------------
    print("\n==================================================================")
    print("FINAL SCORE CATEGORY BREAKDOWN ACROSS 17,716 LOANS")
    print("==================================================================")
    for addr_type in ('current', 'employment', 'property'):
        print(f"\n[{addr_type.upper()} ADDRESS]")
        for cat, cnt in stats[addr_type].most_common():
            print(f"  - {cat:<25}: {cnt:,} ({(cnt/total_loans)*100:.1f}%)")

    elapsed = time.time() - start_total
    print(f"\nAll operations finished successfully in {elapsed:.1f}s!")
    p_cur.close()
    p_conn.close()

if __name__ == '__main__':
    main()
