"""
Standardize category names:
Replace 'SYNONYMS_AND_SHORT_FORMS' with 'SYNONYM_LOW_SCORE' across all address types
in both:
1. v3.soa_followup_client_data_geocoded_v3
2. v3.soa_followup_client_data_v3_geocoded_with_distance
"""

import os
import time
import psycopg2
from dotenv import load_dotenv

import config

def normalize_categories():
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

    t1 = "v3.soa_followup_client_data_geocoded_v3"
    t2 = "v3.soa_followup_client_data_v3_geocoded_with_distance"

    print(f"\n1. Normalizing {t1}...")
    sql1 = f"""
        UPDATE {t1}
        SET 
            soa_current_score_category = CASE 
                WHEN soa_current_score_category = 'SYNONYMS_AND_SHORT_FORMS' AND (soa_current_confidence_score < 90 OR soa_current_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE soa_current_score_category 
            END,
            soa_current_match_classification = CASE 
                WHEN soa_current_match_classification = 'SYNONYMS_AND_SHORT_FORMS' AND (soa_current_confidence_score < 90 OR soa_current_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE soa_current_match_classification 
            END,

            soa_employment_score_category = CASE 
                WHEN soa_employment_score_category = 'SYNONYMS_AND_SHORT_FORMS' AND (soa_employment_confidence_score < 90 OR soa_employment_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE soa_employment_score_category 
            END,
            soa_employment_match_classification = CASE 
                WHEN soa_employment_match_classification = 'SYNONYMS_AND_SHORT_FORMS' AND (soa_employment_confidence_score < 90 OR soa_employment_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE soa_employment_match_classification 
            END,

            soa_property_score_category = CASE 
                WHEN soa_property_score_category = 'SYNONYMS_AND_SHORT_FORMS' AND (soa_property_confidence_score < 90 OR soa_property_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE soa_property_score_category 
            END,
            soa_property_match_classification = CASE 
                WHEN soa_property_match_classification = 'SYNONYMS_AND_SHORT_FORMS' AND (soa_property_confidence_score < 90 OR soa_property_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE soa_property_match_classification 
            END
        WHERE soa_current_score_category = 'SYNONYMS_AND_SHORT_FORMS'
           OR soa_employment_score_category = 'SYNONYMS_AND_SHORT_FORMS'
           OR soa_property_score_category = 'SYNONYMS_AND_SHORT_FORMS';
    """
    cur.execute(sql1)
    print(f"Updated {cur.rowcount} rows in {t1}.")

    print(f"\n2. Normalizing {t2}...")
    sql2 = f"""
        UPDATE {t2}
        SET 
            current_address_score_category = CASE 
                WHEN current_address_score_category = 'SYNONYMS_AND_SHORT_FORMS' AND (current_address_confidence_score < 90 OR current_address_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE current_address_score_category 
            END,

            employment_address_score_category = CASE 
                WHEN employment_address_score_category = 'SYNONYMS_AND_SHORT_FORMS' AND (employment_address_confidence_score < 90 OR employment_address_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE employment_address_score_category 
            END,

            property_score_category = CASE 
                WHEN property_score_category = 'SYNONYMS_AND_SHORT_FORMS' AND (property_confidence_score < 90 OR property_confidence_score IS NULL)
                THEN 'SYNONYM_LOW_SCORE' 
                ELSE property_score_category 
            END
        WHERE current_address_score_category = 'SYNONYMS_AND_SHORT_FORMS'
           OR employment_address_score_category = 'SYNONYMS_AND_SHORT_FORMS'
           OR property_score_category = 'SYNONYMS_AND_SHORT_FORMS';
    """
    cur.execute(sql2)
    print(f"Updated {cur.rowcount} rows in {t2}.")

    conn.commit()
    print("\nCommitted updates successfully!")

    # Check side-by-side counts again
    query_side_by_side = f"""
        SELECT 
            COALESCE(c.score_category, e.score_category, p.score_category) AS score_category,
            COALESCE(c.current_count, 0) AS current_address_count,
            COALESCE(e.employment_count, 0) AS employment_address_count,
            COALESCE(p.property_count, 0) AS property_address_count,
            (COALESCE(c.current_count, 0) + COALESCE(e.employment_count, 0) + COALESCE(p.property_count, 0)) AS total_address_count
        FROM (
            SELECT soa_current_score_category AS score_category, COUNT(*) AS current_count
            FROM {t1}
            GROUP BY soa_current_score_category
        ) c
        FULL OUTER JOIN (
            SELECT soa_employment_score_category AS score_category, COUNT(*) AS employment_count
            FROM {t1}
            GROUP BY soa_employment_score_category
        ) e ON c.score_category = e.score_category
        FULL OUTER JOIN (
            SELECT soa_property_score_category AS score_category, COUNT(*) AS property_count
            FROM {t1}
            GROUP BY soa_property_score_category
        ) p ON COALESCE(c.score_category, e.score_category) = p.score_category
        ORDER BY total_address_count DESC;
    """
    cur.execute(query_side_by_side)
    rows = cur.fetchall()
    print(f"\nFinal Verified Counts in {t1}:")
    print(f"{'Score Category':<25} | {'Current':<8} | {'Employment':<10} | {'Property':<8} | {'Total':<8}")
    print("-" * 70)
    for r in rows:
        print(f"{str(r[0]):<25} | {r[1]:<8} | {r[2]:<10} | {r[3]:<8} | {r[4]:<8}")

    cur.close()
    conn.close()

if __name__ == '__main__':
    normalize_categories()
