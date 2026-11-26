"""
Export all addresses flagged as SPELLING_MISTAKE (Google API score < 90) from v3.soa_followup_client_data_geocoded_v3:
1. Address-level (unpivoted) deduplicated dataset (916 unique addresses)
2. Current address only dataset (345 rows)
3. Wide loan-level dataset (433 rows)
"""

import os
import psycopg2
import pandas as pd
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from dotenv import load_dotenv

from config import REPORTS_DIR

def export_spelling_mistake_csvs():
    print("Connecting to database...")
    conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        dbname=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    cur = conn.cursor()

    table = "v3.soa_followup_client_data_geocoded_v3"
    print(f"Fetching spelling mistake records from {table}...")

    # 1. Fetch unpivoted address records where score_category is SPELLING_MISTAKE
    unpivoted_query = f"""
        WITH all_addrs AS (
            SELECT 
                loan_number,
                'Current Address' AS address_type,
                soa_current_original_address AS original_address,
                soa_current_confidence_score AS confidence_score,
                soa_current_score_category AS score_category,
                soa_current_suspected_misspelled_words AS suspected_misspelled_words,
                soa_current_suggested_spelling_corrections AS suggested_corrections,
                soa_current_remarks AS remarks
            FROM {table}
            WHERE soa_current_score_category = 'SPELLING_MISTAKE'

            UNION ALL

            SELECT 
                loan_number,
                'Employment Address' AS address_type,
                soa_employment_original_address AS original_address,
                soa_employment_confidence_score AS confidence_score,
                soa_employment_score_category AS score_category,
                soa_employment_suspected_misspelled_words AS suspected_misspelled_words,
                soa_employment_suggested_spelling_corrections AS suggested_corrections,
                soa_employment_remarks AS remarks
            FROM {table}
            WHERE soa_employment_score_category = 'SPELLING_MISTAKE'

            UNION ALL

            SELECT 
                loan_number,
                'Property Address' AS address_type,
                soa_property_original_address AS original_address,
                soa_property_confidence_score AS confidence_score,
                soa_property_score_category AS score_category,
                soa_property_suspected_misspelled_words AS suspected_misspelled_words,
                soa_property_suggested_spelling_corrections AS suggested_corrections,
                soa_property_remarks AS remarks
            FROM {table}
            WHERE soa_property_score_category = 'SPELLING_MISTAKE'
        )
        SELECT * FROM all_addrs
        ORDER BY loan_number, address_type;
    """
    cur.execute(unpivoted_query)
    rows = cur.fetchall()
    cols = ['loan_number', 'address_type', 'original_address', 'confidence_score', 'score_category', 
            'suspected_misspelled_words', 'suggested_corrections', 'remarks']
    
    df_raw = pd.DataFrame(rows, columns=cols)
    print(f"Raw address records before deduplication: {len(df_raw)}")

    # Deduplicate: Prioritize Current Address > Employment Address > Property Address
    address_type_order = {'Current Address': 1, 'Employment Address': 2, 'Property Address': 3}
    df_raw['type_rank'] = df_raw['address_type'].map(lambda x: address_type_order.get(x, 4))
    df_sorted = df_raw.sort_values(by=['type_rank', 'loan_number'])
    
    df_unpivoted = df_sorted.drop_duplicates(subset=['original_address'], keep='first').copy()
    df_unpivoted.drop(columns=['type_rank'], inplace=True)
    df_unpivoted = df_unpivoted.sort_values(by=['loan_number', 'address_type']).reset_index(drop=True)
    df_unpivoted.insert(0, 's_no', range(1, len(df_unpivoted) + 1))
    print(f"Total deduplicated unique address records: {len(df_unpivoted)}")

    # 2. Extract Current Address subset
    df_current = df_raw[df_raw['address_type'] == 'Current Address'].drop_duplicates(subset=['original_address']).copy()
    df_current.drop(columns=['type_rank'], errors='ignore', inplace=True)
    df_current.insert(0, 's_no', range(1, len(df_current) + 1))
    print(f"Total Current Address records: {len(df_current)}")

    # 3. Fetch Wide loan-level records
    wide_query = f"""
        SELECT 
            loan_number,
            soa_current_original_address AS current_original_address,
            soa_current_score_category AS current_score_category,
            soa_current_confidence_score AS current_confidence_score,
            soa_current_suspected_misspelled_words AS current_suspected_words,
            soa_current_remarks AS current_remarks,

            soa_employment_original_address AS employment_original_address,
            soa_employment_score_category AS employment_score_category,
            soa_employment_confidence_score AS employment_confidence_score,
            soa_employment_suspected_misspelled_words AS employment_suspected_words,
            soa_employment_remarks AS employment_remarks,

            soa_property_original_address AS property_original_address,
            soa_property_score_category AS property_score_category,
            soa_property_confidence_score AS property_confidence_score,
            soa_property_suspected_misspelled_words AS property_suspected_words,
            soa_property_remarks AS property_remarks
        FROM {table}
        WHERE soa_current_score_category = 'SPELLING_MISTAKE'
           OR soa_employment_score_category = 'SPELLING_MISTAKE'
           OR soa_property_score_category = 'SPELLING_MISTAKE'
        ORDER BY loan_number;
    """
    cur.execute(wide_query)
    wide_rows = cur.fetchall()
    wide_cols = [desc[0] for desc in cur.description]
    df_wide = pd.DataFrame(wide_rows, columns=wide_cols)
    print(f"Total wide loan records: {len(df_wide)}")

    cur.close()
    conn.close()

    # Save function with Excel formatting
    def save_dataset(df_to_save, csv_filename, xlsx_filename, sheet_name):
        csv_path = str(REPORTS_DIR / csv_filename)
        xlsx_path = str(REPORTS_DIR / xlsx_filename)
        
        # Save CSV
        df_to_save.to_csv(csv_path, index=False, encoding='utf-8-sig')
        print(f"Saved CSV: {csv_path} ({len(df_to_save)} rows)")

        # Save Excel
        try:
            clean_df = df_to_save.map(lambda v: ILLEGAL_CHARACTERS_RE.sub('', str(v)) if pd.notnull(v) else '')
            with pd.ExcelWriter(xlsx_path, engine='openpyxl') as writer:
                clean_df.to_excel(writer, index=False, sheet_name=sheet_name)
                ws = writer.sheets[sheet_name]
                for col in ws.columns:
                    max_len = max(len(str(cell.value or '')) for cell in col)
                    col_letter = col[0].column_letter
                    ws.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 55)
            print(f"Saved Excel: {xlsx_path}")
        except Exception as e:
            print(f"Excel export note: {e}")

    # Export all datasets
    save_dataset(df_unpivoted, 
                 'remaining_spelling_mistakes_addresses_unpivoted.csv', 
                 'remaining_spelling_mistakes_addresses_unpivoted.xlsx', 
                 'Unique_916_Addresses')

    save_dataset(df_current, 
                 'remaining_spelling_mistakes_current_addresses.csv', 
                 'remaining_spelling_mistakes_current_addresses.xlsx', 
                 'Current_345_Addresses')

    save_dataset(df_wide, 
                 'remaining_spelling_mistakes_loans_wide.csv', 
                 'remaining_spelling_mistakes_loans_wide.xlsx', 
                 'Wide_433_Loans')

    print("\nAll export tasks completed successfully!")

if __name__ == '__main__':
    export_spelling_mistake_csvs()
