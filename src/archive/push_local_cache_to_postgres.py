"""
Push Local SQLite geocode_cache.db into PostgreSQL v3.geocode_cache
"""

import os
import json
import sqlite3
import psycopg2
from psycopg2.extras import execute_batch
from dotenv import load_dotenv

from config import SQLITE_CACHE_PATH

def main():
    sqlite_path = SQLITE_CACHE_PATH
    if not os.path.exists(sqlite_path):
        print(f"Error: {sqlite_path} does not exist!")
        return

    print("1. Reading local SQLite cache...")
    s_conn = sqlite3.connect(sqlite_path)
    s_cur = s_conn.cursor()
    s_cur.execute("SELECT key, response, saved_at FROM api_cache")
    sqlite_rows = s_cur.fetchall()
    s_conn.close()
    print(f"Loaded {len(sqlite_rows)} rows from SQLite.")

    # Validate JSON integrity
    clean_records = []
    skipped = 0
    for key, resp_text, saved_at in sqlite_rows:
        if not key or not resp_text:
            skipped += 1
            continue
        try:
            # Ensure it is valid JSON
            json.loads(resp_text)
            clean_records.append((key, resp_text, saved_at))
        except Exception:
            skipped += 1

    print(f"Valid records to push: {len(clean_records)} (skipped: {skipped})")

    # Connect to PostgreSQL
    print("2. Connecting to PostgreSQL server...")
    p_conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT', 5432),
        database=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    p_cur = p_conn.cursor()

    # Pre-check row count in v3.geocode_cache
    p_cur.execute("SELECT COUNT(*) FROM v3.geocode_cache;")
    before_count = p_cur.fetchone()[0]
    print(f"PostgreSQL v3.geocode_cache count BEFORE sync: {before_count}")

    # Upsert query
    upsert_query = """
    INSERT INTO v3.geocode_cache (key, response, saved_at)
    VALUES (%s, %s::jsonb, COALESCE(%s::timestamp with time zone, CURRENT_TIMESTAMP))
    ON CONFLICT (key) DO UPDATE SET
        response = EXCLUDED.response,
        saved_at = EXCLUDED.saved_at;
    """

    print("3. Executing batch upsert into v3.geocode_cache...")
    batch_size = 500
    total = len(clean_records)
    inserted = 0

    for i in range(0, total, batch_size):
        chunk = clean_records[i:i + batch_size]
        execute_batch(p_cur, upsert_query, chunk, page_size=len(chunk))
        p_conn.commit()
        inserted += len(chunk)
        print(f"Pushed {inserted}/{total} records ({(inserted/total)*100:.1f}%)...")

    # Post-check
    p_cur.execute("SELECT COUNT(*) FROM v3.geocode_cache;")
    after_count = p_cur.fetchone()[0]
    print(f"\nPostgreSQL v3.geocode_cache count AFTER sync: {after_count}")
    print(f"Net new keys added: {after_count - before_count}")

    p_cur.close()
    p_conn.close()
    print("Sync complete successfully!")

if __name__ == '__main__':
    main()
