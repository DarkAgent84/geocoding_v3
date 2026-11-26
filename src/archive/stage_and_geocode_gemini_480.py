"""
Stage the 480 Gemini-rectified loans into PostgreSQL and execute geocoding using Google Maps API.
Recomputes follow-up distances and updates production table v3.soa_followup_client_data_v3_geocoded_with_distance.
"""

import os
import sys
import time
import math
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import psycopg2
import pandas as pd
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from dotenv import load_dotenv

# Set policies to FLAG so Stage 3 does not stop on residual variants
os.environ["GEO_SPELLING_POLICY"] = "FLAG"
os.environ["GEO_SPELLING_UNCERTAIN_POLICY"] = "FLAG"

from config import SQLITE_CACHE_PATH, REPORTS_DIR

from geocode_soa_3_addresses_complete import ApiClient, DiskCache, derive_coordinates_with_confidence

INPUT_CSV = str(REPORTS_DIR / 'gemini_spelling_rectified_results.csv')
CACHE_DB = SQLITE_CACHE_PATH
REVIEW_CSV = str(REPORTS_DIR / 'soa_gemini_rectified_geocoded_480.csv')
REVIEW_XLSX = str(REPORTS_DIR / 'soa_gemini_rectified_geocoded_480.xlsx')

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        dbname=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )

def prepare_and_stage_data():
    print(f"Loading and deduplicating {INPUT_CSV}...")
    df = pd.read_csv(INPUT_CSV)
    df = df.drop_duplicates(subset=['loan_number', 'address_type'])

    loans = sorted(df['loan_number'].unique())
    print(f"Total unique loans in Gemini results: {len(loans)}")

    # Pivot into wide records per loan
    records = []
    for loan in loans:
        sub = df[df['loan_number'] == loan].set_index('address_type')
        
        c_row = sub.loc['Current Address'] if 'Current Address' in sub.index else None
        e_row = sub.loc['Employment Address'] if 'Employment Address' in sub.index else None
        p_row = sub.loc['Property Address'] if 'Property Address' in sub.index else None

        records.append({
            'loan_number': loan,
            'curr_orig': c_row['original_address'] if c_row is not None else '',
            'curr_rect': c_row['rectified_address'] if c_row is not None else '',
            'curr_had_typo': bool(c_row['has_spelling_mistake']) if c_row is not None else False,
            'curr_words': str(c_row['misspelled_words'] or '') if c_row is not None else '',
            
            'emp_orig': e_row['original_address'] if e_row is not None else '',
            'emp_rect': e_row['rectified_address'] if e_row is not None else '',
            'emp_had_typo': bool(e_row['has_spelling_mistake']) if e_row is not None else False,
            'emp_words': str(e_row['misspelled_words'] or '') if e_row is not None else '',

            'prop_orig': p_row['original_address'] if p_row is not None else '',
            'prop_rect': p_row['rectified_address'] if p_row is not None else '',
            'prop_had_typo': bool(p_row['has_spelling_mistake']) if p_row is not None else False,
            'prop_words': str(p_row['misspelled_words'] or '') if p_row is not None else '',
        })

    wide_df = pd.DataFrame(records)
    print(f"Pivoted into {len(wide_df)} wide loan records.")

    # Create staging table in DB
    conn = get_db_connection()
    cur = conn.cursor()
    stage_table = "v3.soa_gemini_rectified_staging"
    print(f"Creating staging table {stage_table} in PostgreSQL...")
    
    cur.execute(f"DROP TABLE IF EXISTS {stage_table};")
    cur.execute(f"""
        CREATE TABLE {stage_table} (
            loan_number TEXT PRIMARY KEY,
            current_original_address TEXT,
            current_rectified_address TEXT,
            current_had_typo BOOLEAN,
            current_misspelled_words TEXT,
            employment_original_address TEXT,
            employment_rectified_address TEXT,
            employment_had_typo BOOLEAN,
            employment_misspelled_words TEXT,
            property_original_address TEXT,
            property_rectified_address TEXT,
            property_had_typo BOOLEAN,
            property_misspelled_words TEXT,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
        );
    """)

    insert_sql = f"""
        INSERT INTO {stage_table} (
            loan_number,
            current_original_address, current_rectified_address, current_had_typo, current_misspelled_words,
            employment_original_address, employment_rectified_address, employment_had_typo, employment_misspelled_words,
            property_original_address, property_rectified_address, property_had_typo, property_misspelled_words
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """
    insert_data = [
        (
            r['loan_number'],
            r['curr_orig'], r['curr_rect'], r['curr_had_typo'], r['curr_words'],
            r['emp_orig'], r['emp_rect'], r['emp_had_typo'], r['emp_words'],
            r['prop_orig'], r['prop_rect'], r['prop_had_typo'], r['prop_words'],
        )
        for r in records
    ]
    cur.executemany(insert_sql, insert_data)
    conn.commit()
    cur.close()
    conn.close()
    print(f"Successfully staged {len(insert_data)} loans into {stage_table}.")

    return wide_df

def geocode_single_loan(loan_row, client):
    loan_no = loan_row['loan_number']
    
    def process_one(addr):
        if not addr or pd.isna(addr) or str(addr).strip() == '':
            return {
                'lat': None, 'lng': None, 'lat_long': None,
                'score': 0, 'category': 'NO_INPUT', 'status': 'EMPTY',
                'formatted': '', 'loc_type': '', 'remarks': 'Empty address'
            }
        r = derive_coordinates_with_confidence(str(addr), client=client, no_api=False)
        lat = r.get('lat')
        lng = r.get('lng')
        lat_long = f"{lat},{lng}" if (lat is not None and lng is not None) else None
        return {
            'lat': lat,
            'lng': lng,
            'lat_long': lat_long,
            'score': r.get('confidence_score', 0),
            'category': r.get('category', 'UNKNOWN'),
            'status': r.get('status', ''),
            'formatted': r.get('formatted_address', '') or r.get('geocode_formatted_address', ''),
            'loc_type': r.get('location_type', ''),
            'remarks': f"Rectified via Gemini + Geocoded: {r.get('derivation_type', '')}"
        }

    c_res = process_one(loan_row['curr_rect'])
    e_res = process_one(loan_row['emp_rect'])
    p_res = process_one(loan_row['prop_rect'])

    return {
        'loan_number': loan_no,
        'curr_orig': loan_row['curr_orig'],
        'curr_rect': loan_row['curr_rect'],
        'curr_lat': c_res['lat'],
        'curr_lng': c_res['lng'],
        'curr_lat_long': c_res['lat_long'],
        'curr_score': c_res['score'],
        'curr_category': c_res['category'],
        'curr_status': c_res['status'],
        'curr_formatted': c_res['formatted'],
        'curr_loc_type': c_res['loc_type'],
        'curr_remarks': c_res['remarks'],

        'emp_orig': loan_row['emp_orig'],
        'emp_rect': loan_row['emp_rect'],
        'emp_lat': e_res['lat'],
        'emp_lng': e_res['lng'],
        'emp_lat_long': e_res['lat_long'],
        'emp_score': e_res['score'],
        'emp_category': e_res['category'],
        'emp_status': e_res['status'],
        'emp_formatted': e_res['formatted'],
        'emp_loc_type': e_res['loc_type'],
        'emp_remarks': e_res['remarks'],

        'prop_orig': loan_row['prop_orig'],
        'prop_rect': loan_row['prop_rect'],
        'prop_lat': p_res['lat'],
        'prop_lng': p_res['lng'],
        'prop_lat_long': p_res['lat_long'],
        'prop_score': p_res['score'],
        'prop_category': p_res['category'],
        'prop_status': p_res['status'],
        'prop_formatted': p_res['formatted'],
        'prop_loc_type': p_res['loc_type'],
        'prop_remarks': p_res['remarks'],
    }

def run_geocoding_and_update(wide_df):
    api_key = os.getenv("GOOGLE_API_KEY", "").strip()
    cache = DiskCache(CACHE_DB)
    client = ApiClient(api_key, cache=cache, region="in", max_qps=15)

    print(f"\nStarting concurrent geocoding across {len(wide_df)} loans with 4 worker threads...")
    start_time = time.time()
    
    geocoded_results = []
    records = wide_df.to_dict(orient='records')
    total = len(records)

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(geocode_single_loan, r, client): r['loan_number'] for r in records}
        completed_count = 0
        for f in as_completed(futures):
            res = f.result()
            geocoded_results.append(res)
            completed_count += 1
            if completed_count % 50 == 0 or completed_count == total:
                elapsed = time.time() - start_time
                print(f"  Geocoded {completed_count}/{total} loans ({completed_count/total*100:.1f}%) in {elapsed:.1f}s...")

    cache.close()
    total_time = time.time() - start_time
    print(f"Geocoding finished in {total_time:.2f} seconds.")

    geo_df = pd.DataFrame(geocoded_results)

    # 1. Save results table in PostgreSQL
    conn = get_db_connection()
    cur = conn.cursor()
    res_table = "v3.soa_gemini_geocoded_results"
    print(f"\nWriting geocoded results to {res_table}...")

    cur.execute(f"DROP TABLE IF EXISTS {res_table};")
    cur.execute(f"""
        CREATE TABLE {res_table} (
            loan_number TEXT PRIMARY KEY,
            current_rectified_address TEXT,
            current_lat DOUBLE PRECISION,
            current_lng DOUBLE PRECISION,
            current_lat_long TEXT,
            current_score INT,
            current_category TEXT,
            current_status TEXT,
            current_formatted_address TEXT,
            current_remarks TEXT,

            employment_rectified_address TEXT,
            employment_lat DOUBLE PRECISION,
            employment_lng DOUBLE PRECISION,
            employment_lat_long TEXT,
            employment_score INT,
            employment_category TEXT,
            employment_status TEXT,
            employment_formatted_address TEXT,
            employment_remarks TEXT,

            property_rectified_address TEXT,
            property_lat DOUBLE PRECISION,
            property_lng DOUBLE PRECISION,
            property_lat_long TEXT,
            property_score INT,
            property_category TEXT,
            property_status TEXT,
            property_formatted_address TEXT,
            property_remarks TEXT
        );
    """)

    insert_res_sql = f"""
        INSERT INTO {res_table} (
            loan_number,
            current_rectified_address, current_lat, current_lng, current_lat_long, current_score, current_category, current_status, current_formatted_address, current_remarks,
            employment_rectified_address, employment_lat, employment_lng, employment_lat_long, employment_score, employment_category, employment_status, employment_formatted_address, employment_remarks,
            property_rectified_address, property_lat, property_lng, property_lat_long, property_score, property_category, property_status, property_formatted_address, property_remarks
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s
        );
    """
    res_data = [
        (
            r['loan_number'],
            r['curr_rect'], r['curr_lat'], r['curr_lng'], r['curr_lat_long'], r['curr_score'], r['curr_category'], r['curr_status'], r['curr_formatted'], r['curr_remarks'],
            r['emp_rect'], r['emp_lat'], r['emp_lng'], r['emp_lat_long'], r['emp_score'], r['emp_category'], r['emp_status'], r['emp_formatted'], r['emp_remarks'],
            r['prop_rect'], r['prop_lat'], r['prop_lng'], r['prop_lat_long'], r['prop_score'], r['prop_category'], r['prop_status'], r['prop_formatted'], r['prop_remarks'],
        )
        for r in geocoded_results
    ]
    cur.executemany(insert_res_sql, res_data)
    conn.commit()
    print(f"Inserted {len(res_data)} records into {res_table}.")

    # 2. Update production table v3.soa_followup_client_data_v3_geocoded_with_distance
    prod_table = "v3.soa_followup_client_data_v3_geocoded_with_distance"
    print(f"\nUpdating production table {prod_table} with geocoded coordinates & recalculating followup distances...")

    update_sql = f"""
        UPDATE {prod_table} AS main
        SET
            current_address = COALESCE(g.current_rectified_address, main.current_address),
            current_address_lat_long = COALESCE(g.current_lat_long, main.current_address_lat_long),
            current_address_confidence_score = g.current_score,
            current_address_score_category = g.current_category,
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

            employment_address = COALESCE(g.employment_rectified_address, main.employment_address),
            employment_address_lat_long = COALESCE(g.employment_lat_long, main.employment_address_lat_long),
            employment_address_confidence_score = g.employment_score,
            employment_address_score_category = g.employment_category,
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

            property_address = COALESCE(g.property_rectified_address, main.property_address),
            property_address_lat_long = COALESCE(g.property_lat_long, main.property_address_lat_long),
            property_confidence_score = g.property_score,
            property_score_category = g.property_category,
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
        FROM {res_table} AS g
        WHERE main.soa_loan_number = g.loan_number;
    """
    cur.execute(update_sql)
    updated_rows = cur.rowcount
    conn.commit()
    print(f"Production table updated! Total loan followup rows updated: {updated_rows:,}")

    cur.close()
    conn.close()

    # 3. Export clean Review CSV & Excel
    print(f"\nExporting review dataset to {REVIEW_CSV} and {REVIEW_XLSX}...")
    geo_df.to_csv(REVIEW_CSV, index=False, encoding='utf-8-sig')

    try:
        clean_df = geo_df.map(lambda v: ILLEGAL_CHARACTERS_RE.sub('', str(v)) if pd.notnull(v) else '')
        with pd.ExcelWriter(REVIEW_XLSX, engine='openpyxl') as writer:
            clean_df.to_excel(writer, index=False, sheet_name='Geocoded_480_Loans')
            ws = writer.sheets['Geocoded_480_Loans']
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
    print(f"Total Loans Processed: {len(geo_df)}")
    print(f"Current Addresses with Coordinates: {geo_df['curr_lat'].notnull().sum()} / {len(geo_df)}")
    print(f"Employment Addresses with Coordinates: {geo_df['emp_lat'].notnull().sum()} / {len(geo_df)}")
    print(f"Property Addresses with Coordinates: {geo_df['prop_lat'].notnull().sum()} / {len(geo_df)}")
    print("\nCurrent Address Category Distribution:")
    print(geo_df['curr_category'].value_counts().to_string())
    print("\nCurrent Address Average Score:")
    print(f"  Before: ~21.0 -> After: {geo_df['curr_score'].mean():.1f}")
    print("=======================================================")

if __name__ == '__main__':
    staged_df = prepare_and_stage_data()
    run_geocoding_and_update(staged_df)
