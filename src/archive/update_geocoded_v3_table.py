"""
Update v3.soa_followup_client_data_geocoded_v3 with the new geocoding results:
1. From v3.soa_gemini_geocoded_results (480 loans)
2. From v3.soa_remaining_spelling_geocoded_results (449 loans)
Total: 929 loans replaced.
"""

import os
import time
import psycopg2
from dotenv import load_dotenv

import config

def update_table():
    print("Connecting to database...")
    conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        dbname=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    conn.autocommit = False
    cur = conn.cursor()

    target_table = "v3.soa_followup_client_data_geocoded_v3"

    print(f"\n1. Updating {target_table} from Gemini geocoded results (480 loans)...")
    start_time = time.time()

    gemini_update_sql = f"""
        UPDATE {target_table} AS t
        SET
            -- Current Address
            soa_current_normalized_address = COALESCE(g.current_rectified_address, t.soa_current_normalized_address),
            soa_current_confidence_score   = g.current_score,
            soa_current_score_category     = g.current_category,
            soa_current_match_classification = g.current_category,
            soa_current_latitude           = g.current_lat,
            soa_current_longitude          = g.current_lng,
            soa_current_geocode_status     = COALESCE(g.current_status, t.soa_current_geocode_status),
            soa_current_geocode_formatted_address = COALESCE(g.current_formatted_address, t.soa_current_geocode_formatted_address),
            soa_current_remarks            = g.current_remarks,
            soa_current_spelling_error_detected = FALSE,
            soa_current_address_verification = CASE WHEN g.current_score >= 60 THEN 'MATCH' ELSE 'SPELLING_MISTAKE' END,
            soa_current_recommended_geofence_radius_m = CASE 
                WHEN g.current_score >= 90 THEN 100
                WHEN g.current_score >= 70 THEN 250
                WHEN g.current_score >= 60 THEN 500
                ELSE 1000 END,

            -- Employment Address
            soa_employment_normalized_address = COALESCE(g.employment_rectified_address, t.soa_employment_normalized_address),
            soa_employment_confidence_score   = g.employment_score,
            soa_employment_score_category     = g.employment_category,
            soa_employment_match_classification = g.employment_category,
            soa_employment_latitude           = g.employment_lat,
            soa_employment_longitude          = g.employment_lng,
            soa_employment_geocode_status     = COALESCE(g.employment_status, t.soa_employment_geocode_status),
            soa_employment_geocode_formatted_address = COALESCE(g.employment_formatted_address, t.soa_employment_geocode_formatted_address),
            soa_employment_remarks            = g.employment_remarks,
            soa_employment_spelling_error_detected = FALSE,
            soa_employment_address_verification = CASE WHEN g.employment_score >= 60 THEN 'MATCH' ELSE 'SPELLING_MISTAKE' END,
            soa_employment_recommended_geofence_radius_m = CASE 
                WHEN g.employment_score >= 90 THEN 100
                WHEN g.employment_score >= 70 THEN 250
                WHEN g.employment_score >= 60 THEN 500
                ELSE 1000 END,

            -- Property Address
            soa_property_normalized_address = COALESCE(g.property_rectified_address, t.soa_property_normalized_address),
            soa_property_confidence_score   = g.property_score,
            soa_property_score_category     = g.property_category,
            soa_property_match_classification = g.property_category,
            soa_property_latitude           = g.property_lat,
            soa_property_longitude          = g.property_lng,
            soa_property_geocode_status     = COALESCE(g.property_status, t.soa_property_geocode_status),
            soa_property_geocode_formatted_address = COALESCE(g.property_formatted_address, t.soa_property_geocode_formatted_address),
            soa_property_remarks            = g.property_remarks,
            soa_property_spelling_error_detected = FALSE,
            soa_property_address_verification = CASE WHEN g.property_score >= 60 THEN 'MATCH' ELSE 'SPELLING_MISTAKE' END,
            soa_property_recommended_geofence_radius_m = CASE 
                WHEN g.property_score >= 90 THEN 100
                WHEN g.property_score >= 70 THEN 250
                WHEN g.property_score >= 60 THEN 500
                ELSE 1000 END
        FROM v3.soa_gemini_geocoded_results AS g
        WHERE t.loan_number = g.loan_number;
    """
    cur.execute(gemini_update_sql)
    gemini_updated = cur.rowcount
    print(f"Gemini geocoded rows updated: {gemini_updated}")

    print(f"\n2. Updating {target_table} from Remaining threshold geocoded results (449 loans)...")
    remaining_update_sql = f"""
        UPDATE {target_table} AS t
        SET
            -- Current Address
            soa_current_confidence_score   = r.current_final_score,
            soa_current_score_category     = r.current_final_cat,
            soa_current_match_classification = r.current_final_cat,
            soa_current_latitude           = r.current_lat,
            soa_current_longitude          = r.current_lng,
            soa_current_geocode_status     = CASE WHEN r.current_accepted THEN 'OK' ELSE 'SPELLING_MISTAKE' END,
            soa_current_remarks            = r.current_remarks,
            soa_current_spelling_error_detected = NOT r.current_accepted,
            soa_current_address_verification = CASE WHEN r.current_accepted THEN 'MATCH' ELSE 'SPELLING_MISTAKE' END,
            soa_current_recommended_geofence_radius_m = CASE 
                WHEN r.current_final_score >= 90 THEN 100
                WHEN r.current_final_score >= 70 THEN 250
                ELSE 1000 END,

            -- Employment Address
            soa_employment_confidence_score   = r.employment_final_score,
            soa_employment_score_category     = r.employment_final_cat,
            soa_employment_match_classification = r.employment_final_cat,
            soa_employment_latitude           = r.employment_lat,
            soa_employment_longitude          = r.employment_lng,
            soa_employment_geocode_status     = CASE WHEN r.employment_accepted THEN 'OK' ELSE 'SPELLING_MISTAKE' END,
            soa_employment_remarks            = r.employment_remarks,
            soa_employment_spelling_error_detected = NOT r.employment_accepted,
            soa_employment_address_verification = CASE WHEN r.employment_accepted THEN 'MATCH' ELSE 'SPELLING_MISTAKE' END,
            soa_employment_recommended_geofence_radius_m = CASE 
                WHEN r.employment_final_score >= 90 THEN 100
                WHEN r.employment_final_score >= 70 THEN 250
                ELSE 1000 END,

            -- Property Address
            soa_property_confidence_score   = r.property_final_score,
            soa_property_score_category     = r.property_final_cat,
            soa_property_match_classification = r.property_final_cat,
            soa_property_latitude           = r.property_lat,
            soa_property_longitude          = r.property_lng,
            soa_property_geocode_status     = CASE WHEN r.property_accepted THEN 'OK' ELSE 'SPELLING_MISTAKE' END,
            soa_property_remarks            = r.property_remarks,
            soa_property_spelling_error_detected = NOT r.property_accepted,
            soa_property_address_verification = CASE WHEN r.property_accepted THEN 'MATCH' ELSE 'SPELLING_MISTAKE' END,
            soa_property_recommended_geofence_radius_m = CASE 
                WHEN r.property_final_score >= 90 THEN 100
                WHEN r.property_final_score >= 70 THEN 250
                ELSE 1000 END
        FROM v3.soa_remaining_spelling_geocoded_results AS r
        WHERE t.loan_number = r.loan_number;
    """
    cur.execute(remaining_update_sql)
    remaining_updated = cur.rowcount
    print(f"Remaining threshold rows updated: {remaining_updated}")

    conn.commit()
    elapsed = time.time() - start_time
    print(f"\nCommitted updates to {target_table} in {elapsed:.2f} seconds.")
    print(f"Total loan records updated: {gemini_updated + remaining_updated}")

    # Validation of current categories in target_table
    cur.execute(f"""
        SELECT 
            soa_current_score_category, 
            COUNT(*) 
        FROM {target_table}
        GROUP BY soa_current_score_category
        ORDER BY COUNT(*) DESC;
    """)
    print("\nUpdated soa_current_score_category distribution across full 17,716 table:")
    for cat, cnt in cur.fetchall():
        print(f"  {cat}: {cnt}")

    cur.close()
    conn.close()

if __name__ == '__main__':
    update_table()
