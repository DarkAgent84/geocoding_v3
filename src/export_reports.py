"""
Unified Reporting and Deliverables Exporter (export_reports.py)
Generates clean Excel workbooks and CSV reports for stakeholders and client submission.
"""
import os
import re
import argparse
import pandas as pd
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from config import get_db_connection, REPORTS_DIR

def save_styled_dataset(df_to_save, csv_filename, xlsx_filename, sheet_name):
    """Saves a dataframe to both CSV and auto-spaced Excel format."""
    csv_path = str(REPORTS_DIR / csv_filename)
    xlsx_path = str(REPORTS_DIR / xlsx_filename)

    df_to_save.to_csv(csv_path, index=False, encoding='utf-8-sig')
    print(f"Saved CSV: {csv_path} ({len(df_to_save)} rows)")

    try:
        clean_df = df_to_save.map(lambda v: ILLEGAL_CHARACTERS_RE.sub('', str(v)) if pd.notnull(v) else '')
        with pd.ExcelWriter(xlsx_path, engine='openpyxl') as writer:
            clean_df.to_excel(writer, index=False, sheet_name=sheet_name)
            ws = writer.sheets[sheet_name]
            for col in ws.columns:
                max_len = max(len(str(cell.value or '')) for cell in col)
                col_letter = col[0].column_letter
                ws.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 55)
        print(f"Saved Excel: {xlsx_path} (Formatted sheet '{sheet_name}')")
    except Exception as e:
        print(f"Excel export notice: {e}")

def export_spelling_mistake_reports():
    """Exports address-level, current address, and wide loan-level spelling mistake datasets."""
    print("\n--- Generating Spelling Mistake Audit Reports ---")
    conn = get_db_connection()

    table = "v3.soa_followup_client_data_geocoded_v3"

    # 1. Unpivoted dataset
    print("Exporting unpivoted spelling mistake dataset...")
    q_unpivoted = f"""
        WITH unpivoted AS (
            SELECT loan_number, 'current' as address_type, soa_current_address as address,
                   current_address_confidence_score as score, current_address_score_category as category
            FROM {table} WHERE current_address_score_category = 'SPELLING_MISTAKE'
            UNION ALL
            SELECT loan_number, 'employment' as address_type, soa_employment_address as address,
                   employment_address_confidence_score as score, employment_address_score_category as category
            FROM {table} WHERE employment_address_score_category = 'SPELLING_MISTAKE'
            UNION ALL
            SELECT loan_number, 'property' as address_type, soa_property_address as address,
                   property_confidence_score as score, property_score_category as category
            FROM {table} WHERE property_score_category = 'SPELLING_MISTAKE'
        )
        SELECT 
            ROW_NUMBER() OVER (ORDER BY address) as sno,
            address,
            COUNT(*) as frequency,
            ARRAY_TO_STRING(ARRAY_AGG(DISTINCT address_type), ', ') as address_types,
            COUNT(DISTINCT loan_number) as unique_loans_affected
        FROM unpivoted
        WHERE address IS NOT NULL AND TRIM(address) != ''
        GROUP BY address
        ORDER BY frequency DESC, address;
    """
    df_unpivoted = pd.read_sql(q_unpivoted, conn)
    save_styled_dataset(
        df_unpivoted,
        "remaining_spelling_mistakes_addresses_unpivoted.csv",
        "remaining_spelling_mistakes_addresses_unpivoted.xlsx",
        "Unique_Addresses"
    )

    # 2. Wide loan-level dataset
    print("Exporting loan-level wide spelling mistake dataset...")
    q_wide = f"""
        SELECT 
            loan_number,
            soa_current_address, current_address_score_category, current_address_confidence_score,
            soa_employment_address, employment_address_score_category, employment_address_confidence_score,
            soa_property_address, property_score_category, property_confidence_score
        FROM {table}
        WHERE 'SPELLING_MISTAKE' IN (
            current_address_score_category,
            employment_address_score_category,
            property_score_category
        )
        ORDER BY loan_number;
    """
    df_wide = pd.read_sql(q_wide, conn)
    save_styled_dataset(
        df_wide,
        "remaining_spelling_mistakes_loans_wide.csv",
        "remaining_spelling_mistakes_loans_wide.xlsx",
        "Loans_Wide"
    )

    conn.close()
    print("Audit reports generated successfully in reports/ directory.")

def main():
    parser = argparse.ArgumentParser(description="Deliverables & Reporting Exporter")
    parser.add_argument("--type", choices=["spelling", "all"], default="all")
    args = parser.parse_args()

    if args.type in ("spelling", "all"):
        export_spelling_mistake_reports()

if __name__ == "__main__":
    main()
