"""
Unified Data Ingestion Module (ingest.py)
Supports high-speed bulk ingestion of raw SOA dumps and client LAN tables into PostgreSQL.
"""
import os
import sys
import csv
import re
import time
import argparse
import tempfile
import psycopg2
from config import (
    get_db_connection,
    DB_SCHEMA,
    SQL_DIR,
    SOA_RAW_19NOV,
    SOA_RAW_05NOV,
    CLIENT_LAN_RAW
)

date_cols = {'last_instrument_date', 'emi_due_date', 'resolution_date', 'cycle_date', 'disbursal_date'}
int_cols = {'tenure', 'emi_count', 'dpd', 'active_or_inactive'}
numeric_cols = {
    'total_loan_outstanding_amount', 'emi_amount', 'loan_principle_balance_amount',
    'total_dues', 'emi_pemi_dues', 'charges_payable', 'charges_1', 'charges_2',
    'charges_3', 'charges_4', 'charges_5', 'charges_6', 'charges_7', 'charges_8',
    'charges_9', 'charges_10', 'emi_dues_reminder', 'settlement_amount', 'fcl_amount',
    'loan_amount', 'installment_overdue'
}

def clean_col(h):
    h = h.strip()
    if h == 'Group': return 'group_name'
    if h == 'Active or inactive (1 or 0)': return 'active_or_inactive'
    if h == '3 - Avg Res Day Group - L6M': return 'avg_res_day_group_l6m'
    if h == 'Emi / pemi dues': return 'emi_pemi_dues'
    return re.sub(r'[^a-zA-Z0-9]+', '_', h).strip('_').lower()

def clean_date(val):
    if not val: return r'\N'
    val = val.strip()
    if not val or val.lower() in ('null', 'none', 'na', 'n/a'): return r'\N'
    if re.match(r'^\d{4}-\d{2}-\d{2}$', val): return val
    m = re.match(r'^(\d{1,2})[-/](\d{1,2})[-/](\d{4})$', val)
    if m:
        d, mo, y = m.groups()
        return f"{y}-{mo.zfill(2)}-{d.zfill(2)}"
    return r'\N'

def clean_num(val):
    if not val: return r'\N'
    val = val.strip().replace(',', '')
    if not val or val.lower() in ('null', 'none', 'na', 'n/a'): return r'\N'
    try:
        float(val)
        return val
    except ValueError:
        return r'\N'

def clean_int(val):
    if not val: return r'\N'
    val = val.strip().replace(',', '')
    if not val or val.lower() in ('null', 'none', 'na', 'n/a'): return r'\N'
    try:
        return str(int(float(val)))
    except ValueError:
        return r'\N'

def clean_str(val):
    if not val: return r'\N'
    val = val.strip()
    return val if val else r'\N'

def ingest_soa_v4(drop_existing=True):
    """Ingests SOA Master Export Report-19-Nov-2026.csv into v4.soa_table_v4."""
    print("\n--- Ingesting SOA Master Dump into v4.soa_table_v4 ---")
    conn = get_db_connection()
    conn.autocommit = False
    cur = conn.cursor()

    ddl_path = SQL_DIR / "create_soa_table_v4.sql"
    try:
        cur.execute("CREATE SCHEMA IF NOT EXISTS v4;")
        if drop_existing:
            print("Dropping existing v4.soa_table_v4 table...")
            cur.execute("DROP TABLE IF EXISTS v4.soa_table_v4 CASCADE;")

        print("Executing DDL from create_soa_table_v4.sql...")
        with open(ddl_path, 'r', encoding='utf-8') as f:
            cur.execute(f.read())
        conn.commit()

        print(f"Cleaning and staging {SOA_RAW_19NOV}...")
        with tempfile.NamedTemporaryFile(mode='w+', encoding='utf-8', delete=False, newline='') as tmp_f:
            tmp_path = tmp_f.name
            with open(SOA_RAW_19NOV, 'r', encoding='utf-8-sig', errors='replace') as fin:
                reader = csv.reader(fin)
                writer = csv.writer(tmp_f, delimiter=',', quoting=csv.QUOTE_MINIMAL)
                headers = [clean_col(h) for h in next(reader)]
                
                for row in reader:
                    cleaned_row = []
                    for col_name, val in zip(headers, row):
                        if col_name in date_cols:
                            cval = clean_date(val)
                        elif col_name in int_cols:
                            cval = clean_int(val)
                        elif col_name in numeric_cols:
                            cval = clean_num(val)
                        else:
                            cval = clean_str(val)
                        cleaned_row.append(cval)
                    writer.writerow(cleaned_row)

        cols_str = ', '.join([f'"{c}"' for c in headers])
        copy_sql = f"""
            COPY v4.soa_table_v4 ({cols_str}) 
            FROM STDIN 
            WITH (
                FORMAT CSV, 
                HEADER FALSE, 
                NULL '\\N', 
                QUOTE '\"', 
                ESCAPE '\"'
            )
        """

        start_time = time.time()
        print("Streaming data to PostgreSQL via COPY protocol...")
        with open(tmp_path, 'r', encoding='utf-8') as f:
            cur.copy_expert(copy_sql, f)
        conn.commit()
        print(f"Bulk COPY completed in {time.time() - start_time:.2f} seconds.")
        os.remove(tmp_path)

        print("Creating performance indexes...")
        indexes = [
            ("idx_soa_v4_branch", "v4.soa_table_v4 (branch_id)"),
            ("idx_soa_v4_state", "v4.soa_table_v4 (state)"),
            ("idx_soa_v4_bucket", "v4.soa_table_v4 (bucket)"),
            ("idx_soa_v4_disbursal_date", "v4.soa_table_v4 (disbursal_date)"),
            ("idx_soa_v4_dpd", "v4.soa_table_v4 (dpd)"),
            ("idx_soa_v4_customer_id", "v4.soa_table_v4 (customer_id)"),
            ("idx_soa_v4_mobile_number", "v4.soa_table_v4 (mobile_number)")
        ]
        for idx_name, idx_target in indexes:
            cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {idx_target};")
        conn.commit()

        cur.execute("SELECT COUNT(*), COUNT(DISTINCT loan_number) FROM v4.soa_table_v4;")
        rows, distinct_loans = cur.fetchone()
        print(f"Successfully ingested {rows} rows ({distinct_loans} unique loans) into v4.soa_table_v4.")

    except Exception as e:
        conn.rollback()
        print(f"[ERROR] v4 Ingestion failed: {e}", file=sys.stderr)
        raise
    finally:
        cur.close()
        conn.close()

def main():
    parser = argparse.ArgumentParser(description="Unified Ingestion Engine for SOA & Client Data")
    parser.add_argument("--target", choices=["v4", "v3", "all"], default="v4", help="Target dataset to ingest (default: v4)")
    parser.add_argument("--keep-existing", action="store_true", help="Do not drop existing tables")
    args = parser.parse_args()

    drop_existing = not args.keep_existing
    if args.target in ("v4", "all"):
        ingest_soa_v4(drop_existing=drop_existing)

if __name__ == "__main__":
    main()
