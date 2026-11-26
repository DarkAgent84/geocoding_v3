"""
Export only loan_number and original addresses from v3.soa_followup_client_data_geocoded_v3_spelling_mistake to CSV & Excel.
"""

import os
import re
import psycopg2
import pandas as pd
from dotenv import load_dotenv

from config import REPORTS_DIR

ILLEGAL_CHARACTERS_RE = re.compile(r'[\000-\010]|[\013-\014]|[\016-\037]')

def export_original_addresses():
    print("Connecting to database...")
    conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        dbname=os.getenv('DB_NAME'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD')
    )
    cur = conn.cursor()

    table = "v3.soa_followup_client_data_geocoded_v3_spelling_mistake"
    print(f"Fetching loan_number and original addresses from {table}...")

    query = f"""
        SELECT 
            loan_number,
            soa_current_original_address,
            soa_employment_original_address,
            soa_property_original_address
        FROM {table}
        ORDER BY loan_number;
    """
    cur.execute(query)
    rows = cur.fetchall()
    cols = [desc[0] for desc in cur.description]
    cur.close()
    conn.close()

    df = pd.DataFrame(rows, columns=cols)
    print(f"Retrieved {len(df)} rows.")

    csv_path = str(REPORTS_DIR / 'spelling_mistake_loan_and_original_addresses.csv')
    xlsx_path = str(REPORTS_DIR / 'spelling_mistake_loan_and_original_addresses.xlsx')

    # Save CSV
    df.to_csv(csv_path, index=False, encoding='utf-8-sig')
    print(f"Saved CSV: {csv_path}")

    # Clean any illegal Excel characters
    df_clean = df.map(lambda v: ILLEGAL_CHARACTERS_RE.sub('', str(v)) if pd.notnull(v) else '')

    try:
        with pd.ExcelWriter(xlsx_path, engine='openpyxl') as writer:
            df_clean.to_excel(writer, index=False, sheet_name='Original_Addresses')
            ws = writer.sheets['Original_Addresses']
            for col in ws.columns:
                max_len = max(len(str(cell.value or '')) for cell in col)
                col_letter = col[0].column_letter
                ws.column_dimensions[col_letter].width = min(max(max_len + 3, 15), 60)
        print(f"Saved Excel: {xlsx_path}")
    except Exception as e:
        print(f"Excel export note: {e}")

if __name__ == '__main__':
    export_original_addresses()
