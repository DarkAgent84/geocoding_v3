"""
Create dedicated table in schema v3 for records whose score_category is SPELLING_MISTAKE.
Source: v3.soa_followup_client_data_geocoded_v3 (17,716 rows)
Target: v3.soa_followup_client_data_geocoded_v3_spelling_mistake
"""

import os
import time
import psycopg2
from dotenv import load_dotenv

import config

def create_spelling_mistake_table():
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

    source_table = "v3.soa_followup_client_data_geocoded_v3"
    target_table = "v3.soa_followup_client_data_geocoded_v3_spelling_mistake"

    print(f"Creating table {target_table} from {source_table}...")
    start_time = time.time()

    cur.execute(f"DROP TABLE IF EXISTS {target_table};")

    create_sql = f"""
    CREATE TABLE {target_table} AS
    SELECT *
    FROM {source_table}
    WHERE soa_current_score_category = 'SPELLING_MISTAKE'
       OR soa_employment_score_category = 'SPELLING_MISTAKE'
       OR soa_property_score_category = 'SPELLING_MISTAKE';
    """
    cur.execute(create_sql)

    # Add primary key / index
    print(f"Creating indexes on {target_table}...")
    cur.execute(f"ALTER TABLE {target_table} ADD PRIMARY KEY (loan_number);")
    cur.execute(f"CREATE INDEX idx_spelling_current_cat ON {target_table} (soa_current_score_category);")
    cur.execute(f"CREATE INDEX idx_spelling_emp_cat ON {target_table} (soa_employment_score_category);")
    cur.execute(f"CREATE INDEX idx_spelling_prop_cat ON {target_table} (soa_property_score_category);")

    conn.commit()
    elapsed = time.time() - start_time
    print(f"Table created successfully in {elapsed:.2f} seconds.")

    # Validation queries
    cur.execute(f"SELECT COUNT(*) FROM {target_table};")
    total_count = cur.fetchone()[0]

    cur.execute(f"""
        SELECT 
            COUNT(*) FILTER (WHERE soa_current_score_category = 'SPELLING_MISTAKE') AS curr_spelling,
            COUNT(*) FILTER (WHERE soa_employment_score_category = 'SPELLING_MISTAKE') AS emp_spelling,
            COUNT(*) FILTER (WHERE soa_property_score_category = 'SPELLING_MISTAKE') AS prop_spelling,
            COUNT(*) FILTER (WHERE soa_current_score_category = 'SPELLING_MISTAKE' 
                               AND soa_employment_score_category = 'SPELLING_MISTAKE') AS curr_and_emp,
            COUNT(*) FILTER (WHERE soa_current_score_category = 'SPELLING_MISTAKE' 
                               AND soa_property_score_category = 'SPELLING_MISTAKE') AS curr_and_prop,
            COUNT(*) FILTER (WHERE soa_employment_score_category = 'SPELLING_MISTAKE' 
                               AND soa_property_score_category = 'SPELLING_MISTAKE') AS emp_and_prop,
            COUNT(*) FILTER (WHERE soa_current_score_category = 'SPELLING_MISTAKE' 
                               AND soa_employment_score_category = 'SPELLING_MISTAKE' 
                               AND soa_property_score_category = 'SPELLING_MISTAKE') AS all_three
        FROM {target_table};
    """)
    stats = cur.fetchone()

    print("\n=== Validation Statistics ===")
    print(f"Total rows in {target_table}: {total_count}")
    print(f"  - Loans with Current Address Spelling Mistake   : {stats[0]}")
    print(f"  - Loans with Employment Address Spelling Mistake: {stats[1]}")
    print(f"  - Loans with Property Address Spelling Mistake  : {stats[2]}")
    print(f"  - Loans with BOTH Current & Employment typos    : {stats[3]}")
    print(f"  - Loans with BOTH Current & Property typos      : {stats[4]}")
    print(f"  - Loans with BOTH Employment & Property typos   : {stats[5]}")
    print(f"  - Loans with ALL 3 addresses having typos       : {stats[6]}")

    cur.close()
    conn.close()

if __name__ == '__main__':
    create_spelling_mistake_table()
