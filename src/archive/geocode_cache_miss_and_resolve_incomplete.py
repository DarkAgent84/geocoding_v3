"""
Geocode CACHE_MISS Records via Google API & Resolve Incomplete Address Lat/Long
1. Geocodes all 139 CACHE_MISS address instances (122 unique addresses across 121 loans) via live Google API.
2. Caches responses in local SQLite geocode_cache.db and pushes them to v3.geocode_cache.
3. Updates v3.soa_followup_client_data_geocoded_v3.
4. Resolves the 1 loan (FEDMUM0BL0531894) where INCOMPLETE_ADDRESS had coordinates by nullifying lat/long.
5. Synchronizes v3.soa_followup_client_data_v3_geocoded_with_distance and recalculates distances.
"""

import os
import sys

# Pass spelling mistakes through to geocoding
os.environ["GEO_SPELLING_POLICY"] = "FLAG"
os.environ["GEO_SPELLING_UNCERTAIN_POLICY"] = "FLAG"

import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import psycopg2
from psycopg2.extras import execute_batch
from dotenv import load_dotenv

from config import SQLITE_CACHE_PATH

from geocode_soa_3_addresses_complete import (
    ApiClient,
    DiskCache,
    derive_coordinates_with_confidence,
    sanitize_address,
    geofence_for_score
)

def normalize_score_category(score, cat_raw, spelling_err=False):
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
    start_time = time.time()
    print("==================================================================")
    print("GEOCODING CACHE_MISS RECORDS VIA LIVE GOOGLE API")
    print("==================================================================")

    api_key = os.getenv("GOOGLE_API_KEY", "").strip()
    if not api_key:
        print("Error: GOOGLE_API_KEY is not set in .env!")
        return

    sqlite_cache_path = SQLITE_CACHE_PATH
    cache = DiskCache(sqlite_cache_path)
    client = ApiClient(api_key=api_key, cache=cache, max_qps=10)

    p_conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT', 5432),
        database=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    p_cur = p_conn.cursor()

    # -------------------------------------------------------------------
    # Step 1: Fetch Loans with CACHE_MISS
    # -------------------------------------------------------------------
    print("\n1. Fetching loans with CACHE_MISS from v3.soa_followup_client_data_geocoded_v3...")
    query = """
        SELECT 
            loan_number,
            soa_current_original_address,
            soa_current_normalized_address,
            soa_current_score_category,
            soa_employment_original_address,
            soa_employment_normalized_address,
            soa_employment_score_category,
            soa_property_original_address,
            soa_property_normalized_address,
            soa_property_score_category
        FROM v3.soa_followup_client_data_geocoded_v3
        WHERE soa_current_score_category = 'CACHE_MISS'
           OR soa_employment_score_category = 'CACHE_MISS'
           OR soa_property_score_category = 'CACHE_MISS';
    """
    p_cur.execute(query)
    miss_rows = p_cur.fetchall()
    print(f"Found {len(miss_rows)} loans with CACHE_MISS.")

    # Collect distinct addresses to geocode
    unique_addrs = set()
    for row in miss_rows:
        (lno, c_raw, c_norm, c_cat, e_raw, e_norm, e_cat, p_raw, p_norm, p_cat) = row
        if c_cat == 'CACHE_MISS':
            addr = c_norm or c_raw
            if addr and str(addr).strip(): unique_addrs.add(str(addr).strip())
        if e_cat == 'CACHE_MISS':
            addr = e_norm or e_raw
            if addr and str(addr).strip(): unique_addrs.add(str(addr).strip())
        if p_cat == 'CACHE_MISS':
            addr = p_norm or p_raw
            if addr and str(addr).strip(): unique_addrs.add(str(addr).strip())

    print(f"Total distinct addresses to geocode via Google API: {len(unique_addrs)}")

    # -------------------------------------------------------------------
    # Step 2: Geocode Distinct Addresses with ThreadPool
    # -------------------------------------------------------------------
    print("\n2. Executing Google API calls across 4 worker threads...")
    geocoded_cache = {}

    def geocode_one(raw_addr):
        san, _ = sanitize_address(raw_addr)
        if not san:
            return raw_addr, {
                'lat': None, 'lng': None, 'score': 0, 'category': 'INCOMPLETE_ADDRESS',
                'status': 'INCOMPLETE', 'formatted': '', 'loc_type': '',
                'remarks': 'Sanitized to empty', 'spelling_err': False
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

            # If incomplete, lat/long must be None
            if cat == 'INCOMPLETE_ADDRESS':
                lat = None
                lng = None

            return raw_addr, {
                'lat': lat, 'lng': lng, 'score': score, 'category': cat,
                'status': stat, 'formatted': fmt, 'loc_type': loc_type,
                'remarks': f"Google API: {rem}", 'spelling_err': spelling_err
            }
        except Exception as e:
            return raw_addr, {
                'lat': None, 'lng': None, 'score': 0, 'category': 'CACHE_MISS',
                'status': f"ERROR: {e}", 'formatted': '', 'loc_type': '',
                'remarks': f"API Error: {e}", 'spelling_err': False
            }

    completed = 0
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(geocode_one, addr): addr for addr in unique_addrs}
        for fut in as_completed(futures):
            addr_key, res_dict = fut.result()
            geocoded_cache[addr_key] = res_dict
            completed += 1
            if completed % 25 == 0 or completed == len(unique_addrs):
                print(f"Geocoded {completed}/{len(unique_addrs)} addresses...")

    print(f"Live API geocoding complete! Total API calls recorded: {client.stats.get('api_calls', 0)}")

    # -------------------------------------------------------------------
    # Step 3: Update v3.soa_followup_client_data_geocoded_v3
    # -------------------------------------------------------------------
    print("\n3. Updating geocoded results in PostgreSQL table...")
    update_curr_sql = """
        UPDATE v3.soa_followup_client_data_geocoded_v3
        SET
            soa_current_latitude = %s,
            soa_current_longitude = %s,
            soa_current_confidence_score = %s,
            soa_current_score_category = %s,
            soa_current_match_classification = %s,
            soa_current_geocode_status = %s,
            soa_current_geocode_formatted_address = %s,
            soa_current_remarks = %s,
            soa_current_spelling_error_detected = %s,
            soa_current_recommended_geofence_radius_m = %s
        WHERE loan_number = %s;
    """
    update_emp_sql = """
        UPDATE v3.soa_followup_client_data_geocoded_v3
        SET
            soa_employment_latitude = %s,
            soa_employment_longitude = %s,
            soa_employment_confidence_score = %s,
            soa_employment_score_category = %s,
            soa_employment_match_classification = %s,
            soa_employment_geocode_status = %s,
            soa_employment_geocode_formatted_address = %s,
            soa_employment_remarks = %s,
            soa_employment_spelling_error_detected = %s,
            soa_employment_recommended_geofence_radius_m = %s
        WHERE loan_number = %s;
    """
    update_prop_sql = """
        UPDATE v3.soa_followup_client_data_geocoded_v3
        SET
            soa_property_latitude = %s,
            soa_property_longitude = %s,
            soa_property_confidence_score = %s,
            soa_property_score_category = %s,
            soa_property_match_classification = %s,
            soa_property_geocode_status = %s,
            soa_property_geocode_formatted_address = %s,
            soa_property_remarks = %s,
            soa_property_spelling_error_detected = %s,
            soa_property_recommended_geofence_radius_m = %s
        WHERE loan_number = %s;
    """

    curr_updates, emp_updates, prop_updates = [], [], []

    for row in miss_rows:
        (lno, c_raw, c_norm, c_cat, e_raw, e_norm, e_cat, p_raw, p_norm, p_cat) = row
        if c_cat == 'CACHE_MISS':
            addr = str(c_norm or c_raw or "").strip()
            r = geocoded_cache.get(addr)
            if r:
                curr_updates.append((
                    r['lat'], r['lng'], r['score'], r['category'], r['category'],
                    r['status'], r['formatted'], r['remarks'], r['spelling_err'],
                    geofence_for_score(r['score']), lno
                ))
        if e_cat == 'CACHE_MISS':
            addr = str(e_norm or e_raw or "").strip()
            r = geocoded_cache.get(addr)
            if r:
                emp_updates.append((
                    r['lat'], r['lng'], r['score'], r['category'], r['category'],
                    r['status'], r['formatted'], r['remarks'], r['spelling_err'],
                    geofence_for_score(r['score']), lno
                ))
        if p_cat == 'CACHE_MISS':
            addr = str(p_norm or p_raw or "").strip()
            r = geocoded_cache.get(addr)
            if r:
                prop_updates.append((
                    r['lat'], r['lng'], r['score'], r['category'], r['category'],
                    r['status'], r['formatted'], r['remarks'], r['spelling_err'],
                    geofence_for_score(r['score']), lno
                ))

    if curr_updates:
        execute_batch(p_cur, update_curr_sql, curr_updates)
    if emp_updates:
        execute_batch(p_cur, update_emp_sql, emp_updates)
    if prop_updates:
        execute_batch(p_cur, update_prop_sql, prop_updates)
    p_conn.commit()
    print(f"Updated Current: {len(curr_updates)}, Employment: {len(emp_updates)}, Property: {len(prop_updates)}.")

    # -------------------------------------------------------------------
    # Step 4: Resolve 1 INCOMPLETE_ADDRESS with Lat/Long (FEDMUM0BL0531894)
    # -------------------------------------------------------------------
    print("\n4. Resolving 1 INCOMPLETE_ADDRESS with lat/long (FEDMUM0BL0531894)...")
    resolve_inc_sql = """
        UPDATE v3.soa_followup_client_data_geocoded_v3
        SET
            soa_current_latitude = NULL,
            soa_current_longitude = NULL,
            soa_current_geocode_status = 'INCOMPLETE_ADDRESS',
            soa_current_remarks = 'Resolved: INCOMPLETE_ADDRESS coordinates set to NULL',
            soa_employment_latitude = NULL,
            soa_employment_longitude = NULL,
            soa_employment_geocode_status = 'INCOMPLETE_ADDRESS',
            soa_employment_remarks = 'Resolved: INCOMPLETE_ADDRESS coordinates set to NULL'
        WHERE loan_number = 'FEDMUM0BL0531894';
    """
    p_cur.execute(resolve_inc_sql)
    p_conn.commit()
    print("Resolved FEDMUM0BL0531894 (lat/long set to NULL).")

    # -------------------------------------------------------------------
    # Step 5: Sync Local SQLite Cache to PostgreSQL v3.geocode_cache
    # -------------------------------------------------------------------
    print("\n5. Syncing new Google API responses from SQLite to PostgreSQL v3.geocode_cache...")
    import sqlite3
    s_conn = sqlite3.connect(sqlite_cache_path)
    s_cur = s_conn.cursor()
    s_cur.execute("SELECT key, response, saved_at FROM api_cache WHERE saved_at >= datetime('now', '-10 minutes')")
    new_cache_rows = s_cur.fetchall()
    s_conn.close()

    if new_cache_rows:
        upsert_cache_sql = """
            INSERT INTO v3.geocode_cache (key, response, saved_at)
            VALUES (%s, %s::jsonb, COALESCE(%s::timestamp with time zone, CURRENT_TIMESTAMP))
            ON CONFLICT (key) DO UPDATE SET
                response = EXCLUDED.response,
                saved_at = EXCLUDED.saved_at;
        """
        execute_batch(p_cur, upsert_cache_sql, new_cache_rows)
        p_conn.commit()
        print(f"Synced {len(new_cache_rows)} newly generated cache entries to v3.geocode_cache.")
    else:
        print("No new cache entries needed sync.")

    # -------------------------------------------------------------------
    # Step 6: Synchronize Followup Distances
    # -------------------------------------------------------------------
    print("\n6. Synchronizing v3.soa_followup_client_data_v3_geocoded_with_distance...")
    sync_dist_sql = """
        UPDATE v3.soa_followup_client_data_v3_geocoded_with_distance AS main
        SET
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
        WHERE main.soa_loan_number = g.loan_number
          AND (main.soa_loan_number IN (SELECT loan_number FROM v3.soa_followup_client_data_geocoded_v3 WHERE 
                 soa_current_score_category = 'CACHE_MISS' OR soa_employment_score_category = 'CACHE_MISS' OR soa_property_score_category = 'CACHE_MISS')
               OR main.soa_loan_number = 'FEDMUM0BL0531894');
    """
    p_cur.execute(sync_dist_sql)
    p_conn.commit()
    print("Synchronized followup distances for updated loans.")

    # -------------------------------------------------------------------
    # Step 7: Final Verification Check
    # -------------------------------------------------------------------
    print("\n7. Final Verification:")
    p_cur.execute("""
        SELECT 
            COUNT(CASE WHEN soa_current_score_category = 'CACHE_MISS' THEN 1 END) as curr_miss,
            COUNT(CASE WHEN soa_employment_score_category = 'CACHE_MISS' THEN 1 END) as emp_miss,
            COUNT(CASE WHEN soa_property_score_category = 'CACHE_MISS' THEN 1 END) as prop_miss,
            COUNT(CASE WHEN soa_current_score_category = 'INCOMPLETE_ADDRESS' AND soa_current_latitude IS NOT NULL THEN 1 END) as curr_inc_lat,
            COUNT(CASE WHEN soa_employment_score_category = 'INCOMPLETE_ADDRESS' AND soa_employment_latitude IS NOT NULL THEN 1 END) as emp_inc_lat,
            COUNT(CASE WHEN soa_property_score_category = 'INCOMPLETE_ADDRESS' AND soa_property_latitude IS NOT NULL THEN 1 END) as prop_inc_lat
        FROM v3.soa_followup_client_data_geocoded_v3;
    """)
    final_stats = p_cur.fetchone()
    print(f"  Remaining CACHE_MISS (Current/Emp/Prop): {final_stats[0]} / {final_stats[1]} / {final_stats[2]}")
    print(f"  INCOMPLETE_ADDRESS with coordinates: {final_stats[3] + final_stats[4] + final_stats[5]} (must be 0)")

    elapsed = time.time() - start_time
    print(f"\nAll operations finished successfully in {elapsed:.1f}s!")
    p_cur.close()
    p_conn.close()

if __name__ == '__main__':
    main()
