"""
Multi-Account Gemini Spelling Detection & Rectification Pipeline
Processes 916 deduplicated unpivoted addresses from remaining_spelling_mistakes_addresses_unpivoted.csv
across 2 Pro accounts + 1 Normal account with automatic checkpointing and rate limiting.
"""

import os
import re
import json
import time
import queue
import threading
import requests
import pandas as pd
from config import REPORTS_DIR, ENV_FILE

# Load .env
load_dotenv(ENV_FILE)

# ---------------------------------------------------------------------------
# 1. API Configuration & Paths
# ---------------------------------------------------------------------------
MODEL_NAME = "gemini-3.5-flash"

ACCOUNTS = [
    {"name": "Pro-1",   "key": os.getenv("GEMINI_PRO_KEY_1"),   "min_delay_sec": 0.5, "model": MODEL_NAME},
    {"name": "Pro-2",   "key": os.getenv("GEMINI_PRO_KEY_2"),   "min_delay_sec": 0.5, "model": MODEL_NAME},
    {"name": "Normal",  "key": os.getenv("GEMINI_NORMAL_KEY"),  "min_delay_sec": 4.5, "model": MODEL_NAME},
]

INPUT_CSV = str(REPORTS_DIR / 'remaining_spelling_mistakes_addresses_unpivoted.csv')
OUTPUT_CSV = str(REPORTS_DIR / 'remaining_spelling_rectified_results.csv')
OUTPUT_XLSX = str(REPORTS_DIR / 'remaining_spelling_rectified_results.xlsx')
CHECKPOINT_FILE = str(REPORTS_DIR / 'gemini_remaining_completed_sno.txt')
BATCH_SIZE = 15  # 15 addresses per API call (~62 batches total across 3 accounts)

# ---------------------------------------------------------------------------
# 2. Prompts
# ---------------------------------------------------------------------------
SYSTEM_PROMPT = """You are an expert Indian address normalization and spell-checking assistant.
Analyze each address for genuine spelling mistakes and produce a rectified address.

CRITICAL RULES:
1. DO NOT change valid Indian regional words, locality suffixes, or vernacular descriptors:
   - 'same' / 'samne' (opposite in Gujarati/Hindi)
   - 'piche' / 'pichhe' (behind)
   - 'baju' / 'baju ma' (next to / beside in Gujarati)
   - 'wada', 'wadi', 'gala' (commercial shop/unit in Maharashtra), 'fali', 'dhani', 'nagla', 'pura', 'vas', 'vali', 'wali'
   - 'hobli', 'taluk', 'gram', 'mauza', 'khet', 'chawl', 'mohalla', 'bazar', 'pada'
2. DO NOT change Indian proper nouns, surnames, or landmarks (e.g. 'Pali', 'Jain Mandir', 'Mali', 'Ashapura', 'Becharaji', 'Jigani').
3. DO detect and rectify genuine transcription typos:
   - 'streat' -> 'street', 'raod' -> 'road', 'oppsite' -> 'opposite', 'nera' -> 'near'
   - 'collag'/'collage road' -> 'college road', 'schoot' -> 'school', 'buikding' -> 'building'
   - leetspeak: 's0uth' -> 'south', 'c0lony' -> 'colony'

You must return ONLY a valid JSON array of objects.
"""

def build_user_prompt(batch_records):
    addresses_payload = []
    for r in batch_records:
        addresses_payload.append({
            "s_no": int(r["s_no"]),
            "loan_number": str(r["loan_number"]),
            "address_type": str(r["address_type"]),
            "original_address": str(r.get("original_address", "")),
            "suspected_words": str(r.get("suspected_misspelled_words", "")) if pd.notnull(r.get("suspected_misspelled_words")) else "",
            "suggested_corrections": str(r.get("suggested_corrections", "")) if pd.notnull(r.get("suggested_corrections")) else ""
        })

    return f"""Analyze the following Indian addresses. For each address:
1. Determine whether there is a genuine spelling mistake (has_spelling_mistake: true/false).
2. List any misspelled_words and suggested_corrections. If none, provide empty lists [].
3. Provide rectified_address:
   - If has_spelling_mistake is true: provide the address with spelling mistakes corrected.
   - If has_spelling_mistake is false: keep the EXACT original_address unchanged.
4. Provide brief remarks explaining your determination (e.g. 'Valid Gujarati word same retained', or 'Corrected streat to street').

Addresses:
{json.dumps(addresses_payload, indent=2)}

Format your response as a JSON array with this exact structure for each item:
[
  {{
    "s_no": 1,
    "loan_number": "...",
    "address_type": "...",
    "original_address": "...",
    "has_spelling_mistake": true/false,
    "misspelled_words": ["..."],
    "suggested_corrections": ["..."],
    "rectified_address": "...",
    "remarks": "..."
  }}
]
"""

# ---------------------------------------------------------------------------
# 3. API Invocation
# ---------------------------------------------------------------------------
def call_gemini(account, prompt):
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{account['model']}:generateContent?key={account['key']}"
    headers = {"Content-Type": "application/json"}
    body = {
        "contents": [{"parts": [{"text": SYSTEM_PROMPT + "\n\n" + prompt}]}],
        "generationConfig": {
            "temperature": 0.1,
            "responseMimeType": "application/json"
        }
    }
    
    resp = requests.post(url, headers=headers, json=body, timeout=60)
    if resp.status_code == 429:
        raise RuntimeError("RATE_LIMIT")
    if resp.status_code == 503:
        raise RuntimeError("SERVICE_UNAVAILABLE")
    resp.raise_for_status()
    
    data = resp.json()
    text = data['candidates'][0]['content']['parts'][0]['text']
    return json.loads(text)

# ---------------------------------------------------------------------------
# 4. Worker Thread
# ---------------------------------------------------------------------------
def worker_thread(account, task_queue, results_lock, completed_snos, total_records):
    print(f"[{account['name']}] Worker started.")
    while not task_queue.empty():
        try:
            batch = task_queue.get_nowait()
        except queue.Empty:
            break

        # Filter out already completed addresses (from checkpoint)
        batch = [r for r in batch if int(r['s_no']) not in completed_snos]
        if not batch:
            task_queue.task_done()
            continue

        prompt = build_user_prompt(batch)
        success = False
        retries = 3

        while not success and retries > 0:
            try:
                parsed_json = call_gemini(account, prompt)
                
                # Index results by s_no
                parsed_by_sno = {}
                for item in parsed_json:
                    try:
                        sno_val = int(item.get("s_no"))
                        parsed_by_sno[sno_val] = item
                    except (ValueError, TypeError):
                        pass

                # Build standardized output records
                flattened = []
                batch_by_sno = {int(r['s_no']): r for r in batch}

                for sno, orig_rec in batch_by_sno.items():
                    res = parsed_by_sno.get(sno, {})
                    has_mistake = res.get("has_spelling_mistake", False)
                    rectified = res.get("rectified_address")
                    
                    if not rectified or not isinstance(rectified, str) or not rectified.strip():
                        rectified = orig_rec.get("original_address", "")
                        has_mistake = False

                    misspelled = res.get("misspelled_words", [])
                    if isinstance(misspelled, list):
                        misspelled_str = ", ".join(str(w) for w in misspelled if w)
                    else:
                        misspelled_str = str(misspelled) if misspelled else ""

                    corrections = res.get("suggested_corrections", [])
                    if isinstance(corrections, list):
                        corrections_str = ", ".join(str(c) for c in corrections if c)
                    else:
                        corrections_str = str(corrections) if corrections else ""

                    flattened.append({
                        "s_no": sno,
                        "loan_number": orig_rec.get("loan_number"),
                        "address_type": orig_rec.get("address_type"),
                        "original_address": orig_rec.get("original_address"),
                        "has_spelling_mistake": has_mistake,
                        "misspelled_words": misspelled_str,
                        "suggested_corrections": corrections_str,
                        "rectified_address": rectified,
                        "remarks": res.get("remarks", "Processed by Gemini"),
                        "confidence_score": orig_rec.get("confidence_score"),
                        "score_category": orig_rec.get("score_category"),
                        "processed_by_account": account["name"]
                    })

                # Write batch incrementally to disk with lock
                with results_lock:
                    df_out = pd.DataFrame(flattened)
                    header = not os.path.exists(OUTPUT_CSV)
                    df_out.to_csv(OUTPUT_CSV, mode='a', header=header, index=False, encoding='utf-8-sig')
                    
                    with open(CHECKPOINT_FILE, 'a', encoding='utf-8') as cp:
                        for sno in batch_by_sno.keys():
                            cp.write(f"{sno}\n")
                            completed_snos.add(sno)

                print(f"[{account['name']}] Processed {len(batch)} addresses ({len(completed_snos)}/{total_records} complete)")
                success = True

            except RuntimeError as e:
                err_msg = str(e)
                if "RATE_LIMIT" in err_msg:
                    print(f"[{account['name']}] Rate limit hit (429)! Backing off for 15s...")
                    time.sleep(15)
                elif "SERVICE_UNAVAILABLE" in err_msg:
                    print(f"[{account['name']}] Service temporary spike (503)! Backing off for 5s...")
                    time.sleep(5)
                retries -= 1
            except Exception as e:
                print(f"[{account['name']}] Error: {e}. Retrying in 5s...")
                time.sleep(5)
                retries -= 1

        if not success:
            print(f"[{account['name']}] Batch failed after retries. Re-queuing...")
            task_queue.put(batch)

        task_queue.task_done()
        time.sleep(account['min_delay_sec'])

# ---------------------------------------------------------------------------
# 5. Main Execution
# ---------------------------------------------------------------------------
def main():
    if not os.path.exists(INPUT_CSV):
        print(f"Error: {INPUT_CSV} not found!")
        return

    df = pd.read_csv(INPUT_CSV)
    records = df.to_dict(orient='records')
    total_records = len(records)
    print(f"Loaded {total_records} distinct address records from {INPUT_CSV}")

    # Load checkpoint if exists
    completed_snos = set()
    if os.path.exists(CHECKPOINT_FILE):
        with open(CHECKPOINT_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line.isdigit():
                    completed_snos.add(int(line))
        print(f"Resuming from checkpoint: {len(completed_snos)} already completed.")

    # Group into batches of BATCH_SIZE
    task_queue = queue.Queue()
    for i in range(0, len(records), BATCH_SIZE):
        chunk = records[i:i + BATCH_SIZE]
        task_queue.put(chunk)

    results_lock = threading.Lock()
    threads = []
    
    active_accounts = [acc for acc in ACCOUNTS if acc['key']]
    if not active_accounts:
        print("Error: No active Gemini API keys found in .env!")
        return

    print(f"Starting {len(active_accounts)} workers across configured accounts...")
    for acc in active_accounts:
        t = threading.Thread(
            target=worker_thread,
            args=(acc, task_queue, results_lock, completed_snos, total_records)
        )
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    print(f"\nAll batches completed! Final results written to: {OUTPUT_CSV}")

    # Final sort & Excel export
    if os.path.exists(OUTPUT_CSV):
        try:
            df_final = pd.read_csv(OUTPUT_CSV)
            if 's_no' in df_final.columns:
                df_final['s_no'] = pd.to_numeric(df_final['s_no'], errors='coerce')
                df_final.sort_values(by='s_no', inplace=True)
                df_final.drop_duplicates(subset=['s_no'], keep='last', inplace=True)
            df_final.to_csv(OUTPUT_CSV, index=False, encoding='utf-8-sig')

            df_clean = df_final.map(
                lambda x: re.sub(r'[\x00-\x08\x0b-\x0c\x0e-\x1f]', '', str(x)) if pd.notnull(x) else ''
            )
            df_clean.to_excel(OUTPUT_XLSX, index=False)
            print(f"Exported sorted clean Excel file: {OUTPUT_XLSX}")
        except Exception as e:
            print(f"Post-processing note: {e}")

if __name__ == '__main__':
    main()
