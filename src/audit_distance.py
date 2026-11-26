"""
Unified Geospatial Distance and Audit Synchronization Engine (audit_distance.py)
Computes Haversine distances between field follow-up GPS check-ins and
geocoded borrower addresses, synchronizing the 124K audit table.
"""
import os
import sys
import math
import time
import argparse
import psycopg2
from config import get_db_connection

def haversine_km(lat1, lon1, lat2, lon2):
    """Calculates geodesic distance in kilometers between two lat/long points."""
    if any(v is None for v in (lat1, lon1, lat2, lon2)):
        return None
    try:
        lat1, lon1, lat2, lon2 = map(math.radians, [float(lat1), float(lon1), float(lat2), float(lon2)])
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = math.sin(dlat / 2.0)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2.0)**2
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
        return 6371.0 * c
    except (ValueError, TypeError):
        return None

def sync_124k_audit_table():
    """
    Synchronizes v3.soa_followup_client_data_v3_geocoded_with_distance (124,167 rows)
    with latest geocoded coordinates and recalculates Haversine distances in SQL.
    """
    print("\n--- Synchronizing 124,167 Audit Records with Geocoded Distances ---")
    start_time = time.time()
    conn = get_db_connection()
    conn.autocommit = False
    cur = conn.cursor()

    target_table = "v3.soa_followup_client_data_v3_geocoded_with_distance"
    source_table = "v3.soa_followup_client_data_geocoded_v3"

    try:
        print(f"Updating {target_table} from {source_table}...")
        cur.execute(f"""
            UPDATE {target_table} sc
            SET 
                current_address_lat_long = src.current_address_lat_long,
                current_address_confidence_score = src.current_address_confidence_score,
                current_address_score_category = src.current_address_score_category,
                employment_address_lat_long = src.employment_address_lat_long,
                employment_address_confidence_score = src.employment_address_confidence_score,
                employment_address_score_category = src.employment_address_score_category,
                property_address_lat_long = src.property_address_lat_long,
                property_confidence_score = src.property_confidence_score,
                property_score_category = src.property_score_category,
                
                -- Haversine distance calculations in SQL
                current_followup_distance_km = CASE 
                    WHEN sc.follow_current_lat IS NOT NULL AND sc.follow_current_long IS NOT NULL 
                         AND src.current_address_lat_long IS NOT NULL AND src.current_address_lat_long != ''
                    THEN 6371.0 * 2 * ASIN(SQRT(
                        POWER(SIN(RADIANS(SPLIT_PART(src.current_address_lat_long, ',', 1)::float - sc.follow_current_lat) / 2), 2) +
                        COS(RADIANS(sc.follow_current_lat)) * COS(RADIANS(SPLIT_PART(src.current_address_lat_long, ',', 1)::float)) *
                        POWER(SIN(RADIANS(SPLIT_PART(src.current_address_lat_long, ',', 2)::float - sc.follow_current_long) / 2), 2)
                    ))
                    ELSE NULL
                END,

                employment_followup_distance_km = CASE 
                    WHEN sc.follow_current_lat IS NOT NULL AND sc.follow_current_long IS NOT NULL 
                         AND src.employment_address_lat_long IS NOT NULL AND src.employment_address_lat_long != ''
                    THEN 6371.0 * 2 * ASIN(SQRT(
                        POWER(SIN(RADIANS(SPLIT_PART(src.employment_address_lat_long, ',', 1)::float - sc.follow_current_lat) / 2), 2) +
                        COS(RADIANS(sc.follow_current_lat)) * COS(RADIANS(SPLIT_PART(src.employment_address_lat_long, ',', 1)::float)) *
                        POWER(SIN(RADIANS(SPLIT_PART(src.employment_address_lat_long, ',', 2)::float - sc.follow_current_long) / 2), 2)
                    ))
                    ELSE NULL
                END,

                property_followup_distance_km = CASE 
                    WHEN sc.follow_current_lat IS NOT NULL AND sc.follow_current_long IS NOT NULL 
                         AND src.property_address_lat_long IS NOT NULL AND src.property_address_lat_long != ''
                    THEN 6371.0 * 2 * ASIN(SQRT(
                        POWER(SIN(RADIANS(SPLIT_PART(src.property_address_lat_long, ',', 1)::float - sc.follow_current_lat) / 2), 2) +
                        COS(RADIANS(sc.follow_current_lat)) * COS(RADIANS(SPLIT_PART(src.property_address_lat_long, ',', 1)::float)) *
                        POWER(SIN(RADIANS(SPLIT_PART(src.property_address_lat_long, ',', 2)::float - sc.follow_current_long) / 2), 2)
                    ))
                    ELSE NULL
                END
            FROM {source_table} src
            WHERE sc.soa_loan_number = src.loan_number;
        """)
        updated_rows = cur.rowcount
        conn.commit()
        print(f"Successfully synchronized {updated_rows} follow-up rows in {time.time() - start_time:.2f} seconds.")

    except Exception as e:
        conn.rollback()
        print(f"[ERROR] Sync failed: {e}", file=sys.stderr)
        raise
    finally:
        cur.close()
        conn.close()

def main():
    parser = argparse.ArgumentParser(description="Unified Audit Distance & Table Synchronization Engine")
    parser.add_argument("--sync", action="store_true", default=True, help="Synchronize the 124K audit table")
    args = parser.parse_args()

    if args.sync:
        sync_124k_audit_table()

if __name__ == "__main__":
    main()
