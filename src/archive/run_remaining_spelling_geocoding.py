"""
Process the remaining 449 spelling mistake loans:
1. Pass through Google Maps Geocoding API with GEO_SPELLING_POLICY=FLAG.
2. Evaluate resulting score:
   - If score >= 90: Accept high-confidence geocoded coordinates & category (POI_MATCH / EXACT_MATCH).
   - If score < 90: Mark category as SPELLING_MISTAKE (score 25, NULL coords).
3. Update production table v3.soa_followup_client_data_v3_geocoded_with_distance and recalculate followup distances.
4. Export review files to CSV and Excel.
"""

import os
import sys
import time
import psycopg2
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from dotenv import load_dotenv

# Set policies to FLAG so Stage 3 passes to Google Maps API
os.environ["GEO_SPELLING_POLICY"] = "FLAG"
os.environ["GEO_SPELLING_UNCERTAIN_POLICY"] = "FLAG"

from config import SQLITE_CACHE_PATH, REPORTS_DIR

from geocode_soa_3_addresses_complete import ApiClient, DiskCache, derive_coordinates_with_confidence

CACHE_DB = SQLITE_CACHE_PATH
REVIEW_CSV = str(REPORTS_DIR / 'remaining_spelling_geocoded_449.csv')
REVIEW_XLSX = str(REPORTS_DIR / 'remaining_spelling_geocoded_449.xlsx')

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        dbname=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )

def fetch_remaining_loans():
    conn = get_db_connection()
    cur = conn.cursor()
    query = """
        SELECT 
            s.loan_number,
            s.soa_current_original_address,
            s.soa_employment_original_address,
            s.soa_property_original_address
        FROM v3.soa_followup_client_data_geocoded_v3_spelling_mistake s
        WHERE NOT EXISTS (
            SELECT 1 FROM v3.soa_gemini_geocoded_results g 
            WHERE g.loan_number = s.loan_number
        )
        ORDER BY s.loan_number;
    """
    cur.execute(query)
    rows = cur.fetchall()
    cols = ['loan_number', 'curr_addr', 'emp_addr', 'prop_addr']
    df = pd.DataFrame(rows, columns=cols)
    cur.close()
    conn.close()
    print(f"Fetched {len(df)} remaining spelling mistake loans from database.")
    return df

def geocode_address_with_threshold_rule(address: str, client):
    if not address or pd.isna(address) or str(address).strip() == '':
        return {
            'raw_score': 0, 'raw_cat': 'NO_INPUT',
            'final_score': 0, 'final_cat': 'INCOMPLETE_ADDRESS',
            'final_lat': None, 'final_lng': None, 'final_lat_long': None,
            'is_accepted': False, 'formatted': '', 'loc_type': '',
            'remarks': 'Empty address'
        }

    res = derive_coordinates_with_confidence(str(address), client=client, no_api=False)
    raw_score = res.get('confidence_score', 0)
    raw_cat = res.get('category', 'UNKNOWN')
    raw_lat = res.get('lat')
    raw_lng = res.get('lng')
    formatted = res.get('formatted_address', '') or res.get('geocode_formatted_address', '')
    loc_type = res.get('location_type', '')

    # Apply Business Rule: Score in 90-100 -> ACCEPT; Score < 90 -> SPELLING_MISTAKE
    if raw_score >= 90 and raw_lat is not None and raw_lng is not None:
        final_score = raw_score
        final_cat = raw_cat
        final_lat = raw_lat
        final_lng = raw_lng
        final_lat_long = f"{final_lat},{final_lng}"
        is_accepted = True
        remarks = f"Accepted via Google API: {raw_cat} (Score {raw_score})"
    else:
        final_score = 25
        final_cat = "SPELLING_MISTAKE"
        final_lat = None
        final_lng = None
        final_lat_long = None
        is_accepted = False
        remarks = f"Score {raw_score} < 90; retained as SPELLING_MISTAKE"

    return {
        'raw_score': raw_score,
        'raw_cat': raw_cat,
        'raw_lat': raw_lat,
        'raw_lng': raw_lng,
        'final_score': final_score,
        'final_cat': final_cat,
        'final_lat': final_lat,
        'final_lng': final_lng,
        'final_lat_long': final_lat_long,
        'is_accepted': is_accepted,
        'formatted': formatted,
        'loc_type': loc_type,
        'remarks': remarks
    }

def process_single_loan(row, client):
    loan_no = row['loan_number']
    
    c_res = geocode_address_with_threshold_rule(row['curr_addr'], client)
    e_res = geocode_address_with_threshold_rule(row['emp_addr'], client)
    p_res = geocode_address_with_threshold_rule(row['prop_addr'], client)

    return {
        'loan_number': loan_no,
        'curr_addr': row['curr_addr'],
        'curr_raw_score': c_res['raw_score'],
        'curr_raw_cat': c_res['raw_cat'],
        'curr_final_score': c_res['final_score'],
        'curr_final_cat': c_res['final_cat'],
        'curr_lat': c_res['final_lat'],
        'curr_lng': c_res['final_lng'],
        'curr_lat_long': c_res['final_lat_long'],
        'curr_accepted': c_res['is_accepted'],
        'curr_formatted': c_res['formatted'],
        'curr_remarks': c_res['remarks'],

        'emp_addr': row['emp_addr'],
        'emp_raw_score': e_res['raw_score'],
        'emp_raw_cat': e_res['raw_cat'],
        'emp_final_score': e_res['final_score'],
        'emp_final_cat': e_res['final_cat'],
        'emp_lat': e_res['final_lat'],
        'emp_lng': e_res['final_lng'],
        'emp_lat_long': e_res['final_lat_long'],
        'emp_accepted': e_res['is_accepted'],
        'emp_formatted': e_res['formatted'],
        'emp_remarks': e_res['remarks'],

        'prop_addr': row['prop_addr'],
        'prop_raw_score': p_res['raw_score'],
        'prop_raw_cat': p_res['raw_cat'],
        'prop_final_score': p_res['final_score'],
        'prop_final_cat': p_res['final_cat'],
        'prop_lat': p_res['final_lat'],
        'prop_lng': p_res['final_lng'],
        'prop_lat_long': p_res['final_lat_long'],
        'prop_accepted': p_res['is_accepted'],
        'prop_formatted': p_res['formatted'],
        'prop_remarks': p_res['remarks'],
    }

def main():
    df = fetch_remaining_loans()
    total = len(df)
    if total == 0:
        print("No remaining loans to process!")
        return

    api_key = os.getenv("GOOGLE_API_KEY", "").strip()
    cache = DiskCache(CACHE_DB)
    client = ApiClient(api_key, cache=cache, region="in", max_qps=15)

    print(f"\nStarting geocoding for {total} loans with 4 worker threads (90-100 threshold rule)...")
    start_time = time.time()
    results = []

    records = df.to_dict(orient='records')
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(process_single_loan, r, client): r['loan_number'] for r in records}
        count = 0
        for f in as_completed(futures):
            res = f.result()
            results.append(res)
            count += 1
            if count % 50 == 0 or count == total:
                elapsed = time.time() - start_time
                print(f"  Processed {count}/{total} loans ({count/total*100:.1f}%) in {elapsed:.1f}s...")

    cache.close()
    elapsed_total = time.time() - start_time
    print(f"Geocoding completed in {elapsed_total:.2f} seconds.")

    res_df = pd.DataFrame(results)

    # 1. Save into database results table
    conn = get_db_connection()
    cur = conn.cursor()
    table_name = "v3.soa_remaining_spelling_geocoded_results"
    print(f"\nStoring results into {table_name}...")

    cur.execute(f"DROP TABLE IF EXISTS {table_name};")
    cur.execute(f"""
        CREATE TABLE {table_name} (
            loan_number TEXT PRIMARY KEY,
            current_address TEXT,
            current_raw_score INT,
            current_raw_cat TEXT,
            current_final_score INT,
            current_final_cat TEXT,
            current_lat DOUBLE PRECISION,
            current_lng DOUBLE PRECISION,
            current_lat_long TEXT,
            current_accepted BOOLEAN,
            current_remarks TEXT,

            employment_address TEXT,
            employment_raw_score INT,
            employment_raw_cat TEXT,
            employment_final_score INT,
            employment_final_cat TEXT,
            employment_lat DOUBLE PRECISION,
            employment_lng DOUBLE PRECISION,
            employment_lat_long TEXT,
            employment_accepted BOOLEAN,
            employment_remarks TEXT,

            property_address TEXT,
            property_raw_score INT,
            property_raw_cat TEXT,
            property_final_score INT,
            property_final_cat TEXT,
            property_lat DOUBLE PRECISION,
            property_lng DOUBLE PRECISION,
            property_lat_long TEXT,
            property_accepted BOOLEAN,
            property_remarks TEXT
        );
    """)

    insert_sql = f"""
        INSERT INTO {table_name} (
            loan_number,
            current_address, current_raw_score, current_raw_cat, current_final_score, current_final_cat, current_lat, current_lng, current_lat_long, current_accepted, current_remarks,
            employment_address, employment_raw_score, employment_raw_cat, employment_final_score, employment_final_cat, employment_lat, employment_lng, employment_lat_long, employment_accepted, employment_remarks,
            property_address, property_raw_score, property_raw_cat, property_final_score, property_final_cat, property_lat, property_lng, property_lat_long, property_accepted, property_remarks
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        );
    """
    insert_data = [
        (
            r['loan_number'],
            r['curr_addr'], r['curr_raw_score'], r['curr_raw_cat'], r['curr_final_score'], r['curr_final_cat'], r['curr_lat'], r['curr_lng'], r['curr_lat_long'], r['curr_accepted'], r['curr_remarks'],
            r['emp_addr'], r['emp_raw_score'], r['emp_raw_cat'], r['emp_final_score'], r['emp_final_cat'], r['emp_lat'], r['emp_lng'], r['emp_lat_long'], r['emp_accepted'], r['emp_remarks'],
            r['prop_addr'], r['prop_raw_score'], r['prop_raw_cat'], r['prop_final_score'], r['prop_final_cat'], r['prop_lat'], r['prop_lng'], r['prop_lat_long'], r['prop_accepted'], r['prop_remarks'],
        )
        for r in results
    ]
    cur.executemany(insert_sql, insert_data)
    conn.commit()
    print(f"Saved {len(insert_data)} rows to {table_name}.")

    # 2. Update production table v3.soa_followup_client_data_v3_geocoded_with_distance
    prod_table = "v3.soa_followup_client_data_v3_geocoded_with_distance"
    print(f"\nUpdating production table {prod_table}...")

    update_sql = f"""
        UPDATE {prod_table} AS main
        SET
            current_address_lat_long = g.current_lat_long,
            current_address_confidence_score = g.current_final_score,
            current_address_score_category = g.current_final_cat,
            current_remarks = g.current_remarks,
            current_followup_distance_km = CASE 
                WHEN g.current_lat IS NOT NULL AND g.current_lng IS NOT NULL 
                     AND main.follow_current_lat IS NOT NULL AND main.follow_current_long IS NOT NULL
                THEN ROUND((
                    (2 * 6371000 * asin(sqrt(
                        power(sin(radians(g.current_lat - main.follow_current_lat) / 2), 2) +
                        cos(radians(main.follow_current_lat)) * cos(radians(g.current_lat)) *
                        power(sin(radians(g.current_lng - main.follow_current_long) / 2), 2)
                    ))) / 1000.0
                )::numeric, 2)
                ELSE NULL
            END,

            employment_address_lat_long = g.employment_lat_long,
            employment_address_confidence_score = g.employment_final_score,
            employment_address_score_category = g.employment_final_cat,
            employment_remarks = g.employment_remarks,
            employment_followup_distance_km = CASE 
                WHEN g.employment_lat IS NOT NULL AND g.employment_lng IS NOT NULL 
                     AND main.follow_current_lat IS NOT NULL AND main.follow_current_long IS NOT NULL
                THEN ROUND((
                    (2 * 6371000 * asin(sqrt(
                        power(sin(radians(g.employment_lat - main.follow_current_lat) / 2), 2) +
                        cos(radians(main.follow_current_lat)) * cos(radians(g.employment_lat)) *
                        power(sin(radians(g.employment_lng - main.follow_current_long) / 2), 2)
                    ))) / 1000.0
                )::numeric, 2)
                ELSE NULL
            END,

            property_address_lat_long = g.property_lat_long,
            property_confidence_score = g.property_final_score,
            property_score_category = g.property_final_cat,
            property_remarks = g.property_remarks,
            property_followup_distance_km = CASE 
                WHEN g.property_lat IS NOT NULL AND g.property_lng IS NOT NULL 
                     AND main.follow_current_lat IS NOT NULL AND main.follow_current_long IS NOT NULL
                THEN ROUND((
                    (2 * 6371000 * asin(sqrt(
                        power(sin(radians(g.property_lat - main.follow_current_lat) / 2), 2) +
                        cos(radians(main.follow_current_lat)) * cos(radians(g.property_lat)) *
                        power(sin(radians(g.property_lng - main.follow_current_long) / 2), 2)
                    ))) / 1000.0
                )::numeric, 2)
                ELSE NULL
            END
        FROM {table_name} AS g
        WHERE main.soa_loan_number = g.loan_number;
    """
    cur.execute(update_sql)
    updated_rows = cur.rowcount
    conn.commit()
    print(f"Production table updated! Total loan followup visit rows updated: {updated_rows:,}")

    cur.close()
    conn.close()

    # 3. Export to CSV & Excel
    print(f"\nExporting review files to {REVIEW_CSV} and {REVIEW_XLSX}...")
    res_df.to_csv(REVIEW_CSV, index=False, encoding='utf-8-sig')

    try:
        clean_df = res_df.map(lambda v: ILLEGAL_CHARACTERS_RE.sub('', str(v)) if pd.notnull(v) else '')
        with pd.ExcelWriter(REVIEW_XLSX, engine='openpyxl') as writer:
            clean_df.to_excel(writer, index=False, sheet_name='Remaining_Spelling_449')
            ws = writer.sheets['Remaining_Spelling_449']
            for col in ws.columns:
                max_len = max(len(str(cell.value or '')) for cell in col)
                col_letter = col[0].column_letter
                ws.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 50)
        print("Excel export complete.")
    except Exception as e:
        print(f"Excel export note: {e}")

    # Summary Statistics
    print("\n=======================================================")
    print("                EXECUTION SUMMARY                     ")
    print("=======================================================")
    print(f"Total Remaining Loans Processed: {len(res_df)}")
    print(f"Current Addresses Accepted (Score >= 90): {res_df['curr_accepted'].sum()} / {len(res_df)} ({res_df['curr_accepted'].mean()*100:.1f}%)")
    print(f"Employment Addresses Accepted (Score >= 90): {res_df['emp_accepted'].sum()} / {len(res_df)} ({res_df['emp_accepted'].mean()*100:.1f}%)")
    print(f"Property Addresses Accepted (Score >= 90): {res_df['prop_accepted'].sum()} / {len(res_df)} ({res_df['prop_accepted'].mean()*100:.1f}%)")
    print("\nCurrent Address Final Category Distribution:")
    print(res_df['curr_final_cat'].value_counts().to_string())
    print("\nCurrent Address Raw Category Distribution (from Google API):")
    print(res_df['curr_raw_cat'].value_counts().to_string())
    print("=======================================================")

if __name__ == '__main__':
    main()
