"""
Data Ingestion Script for Credility Geocoding V3 Database
Ingests:
  1. 'Bucket x to NPA cases.csv'              -> v3.client_lan
  2. 'SOA Master Export Report-05-Nov-2026.csv' -> v3.soa_table_v3
"""

import os
import re
import sys
import time
import argparse
import logging
from typing import Dict, List, Tuple
from dotenv import load_dotenv
import pandas as pd
import numpy as np
import psycopg2
from psycopg2.extras import execute_values

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("DataIngestion")

from config import CLIENT_LAN_RAW, SOA_RAW_05NOV

# Load environment configuration
load_dotenv()

DB_HOST = os.getenv("DB_HOST", "127.0.0.1")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_SCHEMA = os.getenv("DB_SCHEMA", "v3")

FILE_CLIENT_LAN = CLIENT_LAN_RAW
FILE_SOA = SOA_RAW_05NOV

# SOA Date Columns (format DD-MM-YYYY)
SOA_DATE_COLS = [
    'Last instrument date',
    'Emi due date',
    'Resolution Date',
    'Cycle Date',
    'Disbursal Date'
]

# SOA Financial/Amount Columns (NUMERIC(15, 2))
SOA_AMOUNT_COLS = [
    'Total loan outstanding amount',
    'Emi amount',
    'Loan principle balance amount',
    'Total dues',
    'Emi / pemi dues',
    'Charges payable',
    'Charges_1', 'Charges_2', 'Charges_3', 'Charges_4', 'Charges_5',
    'Charges_6', 'Charges_7', 'Charges_8', 'Charges_9', 'Charges_10',
    'Settlement Amount',
    'fcl_amount',
    'Loan Amount',
    'INSTALLMENT_OVERDUE',
    'Emi dues reminder'
]

# SOA Integer Columns
SOA_INTEGER_COLS = [
    'Tenure',
    'Active or inactive (1 or 0)',
    'EMI COUNT',
    'DPD'
]

# SOA Text columns (large content)
SOA_TEXT_COLS = [
    'Current address of the customer',
    'Employment address',
    'Property address',
    'Co applicant 1 address',
    'Co applicant 2 address',
    'Co applicant 3 address',
    'Co applicant 4 address',
    'Guarantor address',
    'Enach Registration URL',
    'Legal status Url'
]

def sanitize_column_name(orig_name: str) -> str:
    """Converts raw CSV column names into sanitized, lower_snake_case SQL column names."""
    name = orig_name.strip()
    if name == "Group":
        return "group_name"  # Rename SQL reserved keyword
    if name == "Active or inactive (1 or 0)":
        return "active_or_inactive"
    if name.startswith("3 - "):
        return "avg_res_day_group_l6m"
    name = re.sub(r'\(.*?\)', '', name)
    name = re.sub(r'[^a-zA-Z0-9]+', '_', name)
    name = name.strip('_').lower()
    return name

def get_db_connection():
    """Establish connection to PostgreSQL database."""
    logger.info(f"Connecting to database {DB_HOST}:{DB_PORT}/{DB_NAME} (User: {DB_USER})...")
    conn = psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=15
    )
    conn.autocommit = False
    return conn

def create_schema_if_not_exists(cursor, schema: str):
    """Ensure the target schema exists."""
    logger.info(f"Ensuring schema '{schema}' exists...")
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")

def build_soa_column_definitions(df_columns: List[str]) -> List[Tuple[str, str, str]]:
    """
    Returns list of (orig_col, clean_col, sql_type) for SOA table.
    """
    col_defs = []
    for c in df_columns:
        clean = sanitize_column_name(c)
        if c == 'Loan number':
            sql_type = "VARCHAR(64) PRIMARY KEY"
        elif c in SOA_DATE_COLS:
            sql_type = "DATE"
        elif c in SOA_AMOUNT_COLS:
            sql_type = "NUMERIC(15, 2)"
        elif c in SOA_INTEGER_COLS:
            if c == 'Active or inactive (1 or 0)':
                sql_type = "SMALLINT"
            else:
                sql_type = "INTEGER"
        elif c in SOA_TEXT_COLS or 'address' in clean or 'url' in clean:
            sql_type = "TEXT"
        else:
            sql_type = "VARCHAR(255)"
        col_defs.append((c, clean, sql_type))
    return col_defs

def ingest_client_lan(conn, schema: str, file_path: str, drop_existing: bool = True):
    """
    Ingests 'Bucket x to NPA cases.csv' into {schema}.client_lan
    """
    logger.info(f"--- Processing {file_path} -> {schema}.client_lan ---")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")

    start_time = time.time()
    df = pd.read_csv(file_path, dtype=str)
    logger.info(f"Read {len(df):,} rows from '{file_path}'")

    # Clean dataframe
    df['LOAN_AGREEMENT_NO'] = df['LOAN_AGREEMENT_NO'].astype(str).str.strip()
    df['BOM BKT'] = df['BOM BKT'].astype(str).str.strip()
    # Filter out empty loan agreements if any
    df = df[df['LOAN_AGREEMENT_NO'] != '']

    with conn.cursor() as cur:
        if drop_existing:
            logger.info(f"Dropping table {schema}.client_lan if exists...")
            cur.execute(f"DROP TABLE IF EXISTS {schema}.client_lan CASCADE;")

        create_ddl = f"""
        CREATE TABLE IF NOT EXISTS {schema}.client_lan (
            loan_agreement_no VARCHAR(50) PRIMARY KEY,
            bom_bkt VARCHAR(20) NOT NULL,
            created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_client_lan_bom_bkt ON {schema}.client_lan (bom_bkt);
        """
        cur.execute(create_ddl)
        logger.info(f"Table {schema}.client_lan created successfully.")

        # Prepare records for insertion
        records = [
            (row['LOAN_AGREEMENT_NO'], row['BOM BKT'])
            for _, row in df.iterrows()
        ]

        logger.info(f"Inserting {len(records):,} records into {schema}.client_lan...")
        insert_query = f"""
        INSERT INTO {schema}.client_lan (loan_agreement_no, bom_bkt)
        VALUES %s
        ON CONFLICT (loan_agreement_no) DO UPDATE 
        SET bom_bkt = EXCLUDED.bom_bkt;
        """
        execute_values(cur, insert_query, records, page_size=2000)
        conn.commit()

    duration = time.time() - start_time
    logger.info(f"Successfully ingested {len(records):,} rows into {schema}.client_lan in {duration:.2f} seconds.")

def ingest_soa_table(conn, schema: str, file_path: str, drop_existing: bool = True):
    """
    Ingests 'SOA Master Export Report-05-Nov-2026.csv' into {schema}.soa_table_v3
    """
    logger.info(f"--- Processing {file_path} -> {schema}.soa_table_v3 ---")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")

    start_time = time.time()
    logger.info(f"Reading '{file_path}' (as text to preserve formatting)...")
    # Read all columns as string first to avoid unintended float conversions (e.g. phone numbers)
    df = pd.read_csv(file_path, dtype=str, low_memory=False)
    logger.info(f"Loaded {len(df):,} rows and {len(df.columns)} columns.")

    # Build column schema
    col_defs = build_soa_column_definitions(df.columns.tolist())
    clean_cols = [c[1] for c in col_defs]

    # Preprocessing DataFrame column by column into native Python types
    logger.info("Transforming data types (dates, amounts, integers, text)...")
    columns_data = []

    for orig_col, clean_col, sql_type in col_defs:
        raw = df[orig_col].fillna('').astype(str).str.strip()
        if orig_col in SOA_DATE_COLS:
            parsed = pd.to_datetime(raw.replace({'': None, 'nan': None}), format='%d-%m-%Y', errors='coerce')
            col_list = [d.date() if pd.notna(d) else None for d in parsed]
        elif orig_col in SOA_AMOUNT_COLS:
            clean_num = raw.str.replace(',', '').replace({'': None, 'nan': None})
            num_s = pd.to_numeric(clean_num, errors='coerce')
            col_list = [round(float(v), 2) if (pd.notna(v) and not np.isnan(v)) else None for v in num_s]
        elif orig_col in SOA_INTEGER_COLS:
            clean_num = raw.str.replace(',', '').replace({'': None, 'nan': None})
            num_s = pd.to_numeric(clean_num, errors='coerce')
            col_list = [int(v) if (pd.notna(v) and not np.isnan(v)) else None for v in num_s]
        else:
            if any(term in clean_col for term in ['mobile', 'phone', 'pincode', 'rcm_email', 'sub_admin_email']):
                col_list = [(re.sub(r'\.0$', '', v) if (v and v != 'nan' and v != 'None') else None) for v in raw]
            else:
                col_list = [(v if (v and v != 'nan' and v != 'None' and v != 'null') else None) for v in raw]
        columns_data.append(col_list)

    records = list(zip(*columns_data))

    with conn.cursor() as cur:
        if drop_existing:
            logger.info(f"Dropping table {schema}.soa_table_v3 if exists...")
            cur.execute(f"DROP TABLE IF EXISTS {schema}.soa_table_v3 CASCADE;")

        # Construct DDL
        col_ddl_lines = [f"    {clean_col} {sql_type}" for _, clean_col, sql_type in col_defs]
        col_ddl_lines.append("    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP")
        ddl_body = ",\n".join(col_ddl_lines)
        create_ddl = f"""
        CREATE TABLE IF NOT EXISTS {schema}.soa_table_v3 (
{ddl_body}
        );
        CREATE INDEX IF NOT EXISTS idx_soa_branch ON {schema}.soa_table_v3 (branch_id);
        CREATE INDEX IF NOT EXISTS idx_soa_state ON {schema}.soa_table_v3 (state);
        CREATE INDEX IF NOT EXISTS idx_soa_bucket ON {schema}.soa_table_v3 (bucket);
        CREATE INDEX IF NOT EXISTS idx_soa_disbursal_date ON {schema}.soa_table_v3 (disbursal_date);
        CREATE INDEX IF NOT EXISTS idx_soa_dpd ON {schema}.soa_table_v3 (dpd);
        """

        logger.info(f"Creating table {schema}.soa_table_v3...")
        cur.execute(create_ddl)
        conn.commit()
        logger.info(f"Table {schema}.soa_table_v3 created successfully with indexes.")

        logger.info(f"Inserting {len(records):,} records into {schema}.soa_table_v3 in batches...")
        cols_sql = ", ".join(clean_cols)
        insert_query = f"INSERT INTO {schema}.soa_table_v3 ({cols_sql}) VALUES %s;"

        batch_start = time.time()
        execute_values(cur, insert_query, records, page_size=2000)
        conn.commit()
        batch_duration = time.time() - batch_start
        logger.info(f"Insert completed in {batch_duration:.2f} seconds.")

    total_duration = time.time() - start_time
    logger.info(f"Successfully ingested {len(records):,} rows into {schema}.soa_table_v3 in {total_duration:.2f} seconds.")

def verify_ingestion(conn, schema: str):
    """Run verification checks on the ingested tables."""
    logger.info(f"--- Running Ingestion Verification on schema '{schema}' ---")
    with conn.cursor() as cur:
        # Check client_lan count
        cur.execute(f"SELECT COUNT(*) FROM {schema}.client_lan;")
        count_client_lan = cur.fetchone()[0]

        # Check soa_table_v3 count
        cur.execute(f"SELECT COUNT(*) FROM {schema}.soa_table_v3;")
        count_soa = cur.fetchone()[0]

        # Check overlap
        cur.execute(f"""
            SELECT COUNT(*) 
            FROM {schema}.client_lan c
            JOIN {schema}.soa_table_v3 s ON c.loan_agreement_no = s.loan_number;
        """)
        overlap_count = cur.fetchone()[0]

        # Check BOM BKT breakdown in client_lan
        cur.execute(f"""
            SELECT bom_bkt, COUNT(*) 
            FROM {schema}.client_lan 
            GROUP BY bom_bkt 
            ORDER BY COUNT(*) DESC;
        """)
        bom_bkt_breakdown = cur.fetchall()

        # Check summary stats from soa_table_v3
        cur.execute(f"""
            SELECT 
                COUNT(*) AS total_loans,
                ROUND(SUM(total_loan_outstanding_amount)::numeric, 2) AS total_outstanding,
                ROUND(AVG(total_loan_outstanding_amount)::numeric, 2) AS avg_outstanding,
                MIN(disbursal_date) AS min_disbursal,
                MAX(disbursal_date) AS max_disbursal
            FROM {schema}.soa_table_v3;
        """)
        soa_summary = cur.fetchone()

        logger.info(f"Verification Results:")
        logger.info(f"  - Table {schema}.client_lan rows      : {count_client_lan:,}")
        logger.info(f"  - Table {schema}.soa_table_v3 rows    : {count_soa:,}")
        logger.info(f"  - Joined Loan Overlap Count           : {overlap_count:,}")
        logger.info(f"  - BOM BKT distribution in client_lan  : {bom_bkt_breakdown}")
        logger.info(f"  - SOA Total Outstanding Amount        : ₹{soa_summary[1]:,}")
        logger.info(f"  - SOA Disbursal Date Range            : {soa_summary[3]} to {soa_summary[4]}")

def main():
    parser = argparse.ArgumentParser(description="Ingest CSV datasets into PostgreSQL database.")
    parser.add_argument("--schema", default=DB_SCHEMA, help=f"Target PostgreSQL schema (default: {DB_SCHEMA})")
    parser.add_argument("--no-drop", action="store_true", help="Do not drop existing tables prior to ingestion")
    args = parser.parse_args()

    schema = args.schema
    drop_existing = not args.no_drop

    logger.info("==================================================")
    logger.info("Credility Geocoding V3 - Data Ingestion Pipeline")
    logger.info(f"Target Database : {DB_HOST}:{DB_PORT}/{DB_NAME}")
    logger.info(f"Target Schema   : {schema}")
    logger.info(f"Drop Existing   : {drop_existing}")
    logger.info("==================================================")

    overall_start = time.time()
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            create_schema_if_not_exists(cur, schema)
            conn.commit()

        # 1. Ingest client_lan
        ingest_client_lan(conn, schema, FILE_CLIENT_LAN, drop_existing=drop_existing)

        # 2. Ingest soa_table_v3
        ingest_soa_table(conn, schema, FILE_SOA, drop_existing=drop_existing)

        # 3. Verify ingestion
        verify_ingestion(conn, schema)

        total_time = time.time() - overall_start
        logger.info(f"Pipeline finished successfully in {total_time:.2f} seconds!")

    except Exception as e:
        logger.error(f"Ingestion failed: {e}", exc_info=True)
        if conn:
            conn.rollback()
        sys.exit(1)
    finally:
        if conn:
            conn.close()
            logger.info("Database connection closed.")

if __name__ == "__main__":
    main()
