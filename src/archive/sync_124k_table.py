"""
Full Synchronization of v3.soa_followup_client_data_v3_geocoded_with_distance
Directly from v3.soa_followup_client_data_geocoded_v3 across all 124,167 rows.
"""

import os
import time
import psycopg2
from dotenv import load_dotenv

import config

def main():
    start_time = time.time()
    print("Connecting to PostgreSQL...")
    conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT', 5432),
        database=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    cur = conn.cursor()

    print("Checking status BEFORE sync in v3.soa_followup_client_data_v3_geocoded_with_distance...")
    cur.execute("""
        SELECT 
            COUNT(CASE WHEN current_address_score_category = 'CACHE_MISS' THEN 1 END),
            COUNT(CASE WHEN employment_address_score_category = 'CACHE_MISS' THEN 1 END),
            COUNT(CASE WHEN property_score_category = 'CACHE_MISS' THEN 1 END),
            COUNT(current_followup_distance_km),
            COUNT(employment_followup_distance_km),
            COUNT(property_followup_distance_km)
        FROM v3.soa_followup_client_data_v3_geocoded_with_distance;
    """)
    before_stats = cur.fetchone()
    print(f"  CACHE_MISS (Curr/Emp/Prop): {before_stats[0]} / {before_stats[1]} / {before_stats[2]}")
    print(f"  Distances (Curr/Emp/Prop): {before_stats[3]:,} / {before_stats[4]:,} / {before_stats[5]:,}")

    print("\nExecuting full synchronization across all 124,167 followup rows...")
    sync_sql = """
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
    cur.execute(sync_sql)
    rows_updated = cur.rowcount
    conn.commit()
    print(f"Updated {rows_updated:,} rows in v3.soa_followup_client_data_v3_geocoded_with_distance.")

    print("\nChecking status AFTER sync in v3.soa_followup_client_data_v3_geocoded_with_distance...")
    cur.execute("""
        SELECT 
            COUNT(CASE WHEN current_address_score_category = 'CACHE_MISS' THEN 1 END),
            COUNT(CASE WHEN employment_address_score_category = 'CACHE_MISS' THEN 1 END),
            COUNT(CASE WHEN property_score_category = 'CACHE_MISS' THEN 1 END),
            COUNT(current_followup_distance_km),
            COUNT(employment_followup_distance_km),
            COUNT(property_followup_distance_km),
            COUNT(CASE WHEN current_followup_distance_km IS NOT NULL 
                         OR employment_followup_distance_km IS NOT NULL 
                         OR property_followup_distance_km IS NOT NULL THEN 1 END) as at_least_one
        FROM v3.soa_followup_client_data_v3_geocoded_with_distance;
    """)
    after_stats = cur.fetchone()
    print(f"  CACHE_MISS (Curr/Emp/Prop): {after_stats[0]} / {after_stats[1]} / {after_stats[2]} (must be 0/0/0)")
    print(f"  Distances (Curr/Emp/Prop): {after_stats[3]:,} / {after_stats[4]:,} / {after_stats[5]:,}")
    print(f"  Rows with at least ONE calculated distance: {after_stats[6]:,}")

    elapsed = time.time() - start_time
    print(f"\nSynchronization completed in {elapsed:.1f}s!")
    cur.close()
    conn.close()

if __name__ == '__main__':
    main()
