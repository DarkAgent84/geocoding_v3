import os
import time
import psycopg2
from dotenv import load_dotenv

import config

conn = psycopg2.connect(
    host=os.getenv('DB_HOST'),
    port=os.getenv('DB_PORT'),
    dbname=os.getenv('DB_NAME'),
    user=os.getenv('DB_USER'),
    password=os.getenv('DB_PASSWORD')
)
cur = conn.cursor()

def get_columns(table_name):
    cur.execute("""
        SELECT column_name 
        FROM information_schema.columns 
        WHERE table_schema = 'v3' AND table_name = %s
        ORDER BY ordinal_position;
    """, (table_name,))
    return [r[0] for r in cur.fetchall()]

target_table = "soa_followup_client_data_v3_short_wide_geocoded"
source_table = "soa_client_data_v3_remaining_wide_geocoded"

cur.execute(f"SELECT COUNT(*) FROM v3.{target_table};")
count_before = cur.fetchone()[0]
print(f"Target table '{target_table}' initial count: {count_before}")

cur.execute(f"SELECT COUNT(*) FROM v3.{source_table};")
source_count = cur.fetchone()[0]
print(f"Source table '{source_table}' count: {source_count}")

target_cols = get_columns(target_table)
source_cols = get_columns(source_table)

insert_cols_str = ", ".join([f'"{c}"' for c in target_cols])
select_cols_str = ", ".join([f'"{c}"' for c in source_cols])

sql = f"""
INSERT INTO v3.{target_table} ({insert_cols_str})
SELECT {select_cols_str}
FROM v3.{source_table}
ON CONFLICT (loan_number) DO NOTHING;
"""

print(f"\nStarting merge of {source_count} rows into {target_table}...")
t0 = time.time()
cur.execute(sql)
rows_inserted = cur.rowcount
conn.commit()
elapsed = time.time() - t0

cur.execute(f"SELECT COUNT(*) FROM v3.{target_table};")
count_after = cur.fetchone()[0]

print(f"Merge successful!")
print(f"Rows inserted: {rows_inserted}")
print(f"Target table final count: {count_after}")
print(f"Time taken: {elapsed:.2f} seconds")

cur.close()
conn.close()

