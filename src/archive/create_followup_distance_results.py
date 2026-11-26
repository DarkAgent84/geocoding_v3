"""
Compute Haversine distance in KILOMETERS between field followup GPS coordinates 
(follow_current_lat, follow_current_long) from soa_followup_client_data_v3 
and all THREE addresses (Current, Employment, Property) in the SAME row,
including remarks for each address.

Columns (20 total):
- loan_number (PRIMARY KEY)
- follow_current_lat_long

Current Address:
- current_address
- current_address_lat_long
- current_address_confidence_score
- current_address_score_category
- current_followup_distance_km
- current_remarks

Employment Address:
- employment_address
- employment_address_lat_long
- employment_address_confidence_score
- employment_address_score_category
- employment_followup_distance_km
- employment_remarks

Property Address:
- property_address
- property_address_lat_long
- property_confidence_score
- property_score_category
- property_followup_distance_km
- property_remarks
"""

import os
import argparse
import psycopg2
from dotenv import load_dotenv

import config

def get_connection():
    return psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        dbname=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )

def haversine_km_sql(lat1_col, lon1_col, lat2_col, lon2_col):
    return f"""
    CASE 
        WHEN {lat1_col} IS NOT NULL AND {lon1_col} IS NOT NULL 
             AND {lat2_col} IS NOT NULL AND {lon2_col} IS NOT NULL
        THEN ROUND((
            (2 * 6371000 * asin(sqrt(
                power(sin(radians({lat2_col} - {lat1_col}) / 2), 2) +
                cos(radians({lat1_col})) * cos(radians({lat2_col})) *
                power(sin(radians({lon2_col} - {lon1_col}) / 2), 2)
            ))) / 1000.0
        )::numeric, 2)
        ELSE NULL
    END
    """

def create_and_populate_table(limit=50, table_name="soa_3_addresses_followup_distance_results_sample50"):
    conn = get_connection()
    cur = conn.cursor()
    schema = os.getenv('DB_SCHEMA', 'v3')
    full_table = f"{schema}.{table_name}"

    print(f"Creating 3-address distance results table: {full_table} (Limit: {limit if limit else 'ALL'})...")

    cur.execute(f"DROP TABLE IF EXISTS {full_table};")

    create_table_sql = f"""
    CREATE TABLE {full_table} (
        loan_number TEXT PRIMARY KEY,
        follow_current_lat_long TEXT NOT NULL,

        -- Current Address
        current_address TEXT,
        current_address_lat_long TEXT,
        current_address_confidence_score INTEGER,
        current_address_score_category TEXT,
        current_followup_distance_km DOUBLE PRECISION,
        current_remarks TEXT,

        -- Employment Address
        employment_address TEXT,
        employment_address_lat_long TEXT,
        employment_address_confidence_score INTEGER,
        employment_address_score_category TEXT,
        employment_followup_distance_km DOUBLE PRECISION,
        employment_remarks TEXT,

        -- Property Address
        property_address TEXT,
        property_address_lat_long TEXT,
        property_confidence_score INTEGER,
        property_score_category TEXT,
        property_followup_distance_km DOUBLE PRECISION,
        property_remarks TEXT
    );
    """
    cur.execute(create_table_sql)

    limit_clause = f"LIMIT {limit}" if limit and limit > 0 else ""

    insert_sql = f"""
    WITH ranked_followup AS (
        SELECT 
            soa_loan_number,
            follow_id,
            follow_datetime,
            follow_selected_address_type,
            follow_current_lat,
            follow_current_long,
            ROW_NUMBER() OVER (
                PARTITION BY soa_loan_number 
                ORDER BY 
                    follow_datetime DESC NULLS LAST,
                    follow_id DESC
            ) as rn
        FROM {schema}.soa_followup_client_data_v3
        WHERE follow_current_lat IS NOT NULL 
          AND follow_current_long IS NOT NULL
    )
    INSERT INTO {full_table} (
        loan_number,
        follow_current_lat_long,

        current_address,
        current_address_lat_long,
        current_address_confidence_score,
        current_address_score_category,
        current_followup_distance_km,
        current_remarks,

        employment_address,
        employment_address_lat_long,
        employment_address_confidence_score,
        employment_address_score_category,
        employment_followup_distance_km,
        employment_remarks,

        property_address,
        property_address_lat_long,
        property_confidence_score,
        property_score_category,
        property_followup_distance_km,
        property_remarks
    )
    SELECT 
        w.loan_number,
        ROUND(f.follow_current_lat::numeric, 6)::text || ', ' || ROUND(f.follow_current_long::numeric, 6)::text AS follow_current_lat_long,

        -- Current Address
        w.soa_current_original_address AS current_address,
        CASE 
            WHEN w.soa_current_latitude IS NOT NULL AND w.soa_current_longitude IS NOT NULL 
            THEN ROUND(w.soa_current_latitude::numeric, 6)::text || ', ' || ROUND(w.soa_current_longitude::numeric, 6)::text
            ELSE NULL 
        END AS current_address_lat_long,
        w.soa_current_confidence_score AS current_address_confidence_score,
        w.soa_current_score_category AS current_address_score_category,
        {haversine_km_sql("w.soa_current_latitude", "w.soa_current_longitude", "f.follow_current_lat", "f.follow_current_long")} AS current_followup_distance_km,
        w.soa_current_remarks AS current_remarks,

        -- Employment Address
        w.soa_employment_original_address AS employment_address,
        CASE 
            WHEN w.soa_employment_latitude IS NOT NULL AND w.soa_employment_longitude IS NOT NULL 
            THEN ROUND(w.soa_employment_latitude::numeric, 6)::text || ', ' || ROUND(w.soa_employment_longitude::numeric, 6)::text
            ELSE NULL 
        END AS employment_address_lat_long,
        w.soa_employment_confidence_score AS employment_address_confidence_score,
        w.soa_employment_score_category AS employment_address_score_category,
        {haversine_km_sql("w.soa_employment_latitude", "w.soa_employment_longitude", "f.follow_current_lat", "f.follow_current_long")} AS employment_followup_distance_km,
        w.soa_employment_remarks AS employment_remarks,

        -- Property Address
        w.soa_property_original_address AS property_address,
        CASE 
            WHEN w.soa_property_latitude IS NOT NULL AND w.soa_property_longitude IS NOT NULL 
            THEN ROUND(w.soa_property_latitude::numeric, 6)::text || ', ' || ROUND(w.soa_property_longitude::numeric, 6)::text
            ELSE NULL 
        END AS property_address_lat_long,
        w.soa_property_confidence_score AS property_confidence_score,
        w.soa_property_score_category AS property_score_category,
        {haversine_km_sql("w.soa_property_latitude", "w.soa_property_longitude", "f.follow_current_lat", "f.follow_current_long")} AS property_followup_distance_km,
        w.soa_property_remarks AS property_remarks

    FROM {schema}.soa_followup_client_data_v3_short_wide_geocoded w
    JOIN ranked_followup f ON w.loan_number = f.soa_loan_number AND f.rn = 1
    ORDER BY w.loan_number
    {limit_clause};
    """

    cur.execute(insert_sql)
    rows_inserted = cur.rowcount
    conn.commit()

    print(f"Successfully inserted {rows_inserted} rows into {full_table}!\n")

    # Display columns
    cur.execute(f"""
        SELECT column_name, data_type 
        FROM information_schema.columns 
        WHERE table_schema = '{schema}' AND table_name = '{table_name}'
        ORDER BY ordinal_position;
    """)
    print("Table columns:")
    for col, dt in cur.fetchall():
        print(f"  {col:38s}: {dt}")

    # Display sample rows
    cur.execute(f"""
        SELECT 
            loan_number,
            follow_current_lat_long,

            current_address_confidence_score,
            current_address_score_category,
            current_followup_distance_km,
            current_remarks,

            employment_address_confidence_score,
            employment_address_score_category,
            employment_followup_distance_km,
            employment_remarks,

            property_confidence_score,
            property_score_category,
            property_followup_distance_km,
            property_remarks
        FROM {full_table}
        ORDER BY loan_number
        LIMIT 5;
    """)
    rows = cur.fetchall()

    print("\n--- First 5 Rows (All 3 Addresses Distances in KM + Remarks) ---")
    for r in rows:
        loan, f_gps, c_score, c_cat, c_dist, c_rem, e_score, e_cat, e_dist, e_rem, p_score, p_cat, p_dist, p_rem = r
        print("=" * 85)
        print(f"Loan: {loan} | Field Followup GPS: {f_gps}")
        print(f"  Current   : Score {c_score:2d} ({c_cat:18s}) | Distance: {str(c_dist):6s} km | Remarks: {str(c_rem)[:65]}")
        print(f"  Employment: Score {e_score:2d} ({e_cat:18s}) | Distance: {str(e_dist):6s} km | Remarks: {str(e_rem)[:65]}")
        print(f"  Property  : Score {p_score:2d} ({p_cat:18s}) | Distance: {str(p_dist):6s} km | Remarks: {str(p_rem)[:65]}")

    cur.close()
    conn.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create 3-address followup distance results table")
    parser.add_argument("--limit", type=int, default=50, help="Number of records (default: 50, 0 for all)")
    parser.add_argument("--table-name", type=str, default="soa_3_addresses_followup_distance_results_sample50", help="Table name")
    args = parser.parse_args()

    create_and_populate_table(limit=args.limit, table_name=args.table_name)
