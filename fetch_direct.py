import sys
import os
import json
import math
from dotenv import load_dotenv

load_dotenv()

# Ensure utf-8 output on Windows console
if sys.platform == "win32":
    import io
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")

import duckdb
from bucket_data import get_bucket_parquet_urls

def sanitize_value(val):
    if val is None:
        return None
    if isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return None
        return val
    if isinstance(val, str):
        cleaned = val.strip()
        return cleaned if cleaned else None
    return str(val)

def fetch_data_direct(number: str):
    """
    Query a Hugging Face bucket parquet file or a legacy 3-digit dataset directly.
    """
    number = str(number).strip()
    if not number.isdigit() or len(number) < 10 or len(number) > 15:
        print(f"[ERROR] Invalid number '{number}'. Must be 10-15 digits.")
        return None

    hf_token = os.getenv("HF_TOKEN", "").strip()
    hf_bucket = os.getenv("HF_BUCKET", "lastwarning/hardhackar009").strip()
    hf_file = os.getenv("HF_FILE", "users_data.parquet").strip()
    hf_dataset = os.getenv("HF_DATASET", "").strip()

    # 3-digit shard routing (e.g., 027 for numbers ending in 027)
    shard_id = number[-3:]
    primary_url = f"https://huggingface.co/datasets/{hf_dataset}/resolve/main/main_shard_{shard_id}.parquet"
    alt_url = f"https://huggingface.co/datasets/{hf_dataset}/resolve/main/alt_shard_{shard_id}.parquet"

    if hf_dataset:
        print(f"[INFO] Searching data for: {number} (Shard: {shard_id})...")
    else:
        print(f"[INFO] Searching {hf_bucket}/{hf_file} for: {number}...")

    con = duckdb.connect(config={
        'max_memory': '250MB',
        'threads': '2',
        'enable_object_cache': 'false',
        'preserve_insertion_order': 'false'
    })
    try:
        con.execute("INSTALL httpfs;")
        con.execute("LOAD httpfs;")
    except Exception as err:
        print(f"[WARN] Could not initialize DuckDB httpfs: {err}")

    if hf_token:
        try:
            con.execute(f"""
                CREATE OR REPLACE SECRET hf_secret (
                    TYPE HUGGINGFACE,
                    TOKEN '{hf_token}'
                );
            """)
        except Exception as err:
            print(f"[WARN] HF Secret setting error: {err}")

    try:
        # Use the bucket by default. HF_DATASET can override it with the legacy 3-digit dataset.
        if hf_dataset:
            primary_url = f"https://huggingface.co/datasets/{hf_dataset}/resolve/main/main_shard_{shard_id}.parquet"
            alt_url = f"https://huggingface.co/datasets/{hf_dataset}/resolve/main/alt_shard_{shard_id}.parquet"
        else:
            try:
                bucket_urls = get_bucket_parquet_urls(hf_bucket, hf_token, hf_file)
                if not bucket_urls:
                    print("[ERROR] No parquet files found in the Hugging Face bucket")
                    return None
                primary_url = bucket_urls
                alt_url = bucket_urls
            except Exception as bucket_error:
                print(f"[ERROR] Could not access Hugging Face bucket: {bucket_error}")
                return None

        sources = []
        for source in (primary_url, alt_url):
            sources.extend(source if isinstance(source, list) else [source])
        sources = list(dict.fromkeys(sources))
        padded_numbers = (number, f" {number}", f"{number} ", f" {number} ")
        main_records = []
        alt_records = []
        last_error = None
        for source in sources:
            escaped = source.replace("'", "''")
            query = f"""
                SELECT mobile, name, fname, address, alt, circle, id, email
                FROM read_parquet('{escaped}')
                WHERE TRIM(CAST(mobile AS VARCHAR)) IN (?, ?, ?, ?)
                   OR TRIM(CAST(alt AS VARCHAR)) IN (?, ?, ?, ?)
            """
            try:
                rel = con.execute(query, padded_numbers + padded_numbers)
                cols = [d[0] for d in rel.description]
                for row in rel.fetchall():
                    record = {col: sanitize_value(value) for col, value in zip(cols, row)}
                    if record["mobile"] == number:
                        main_records.append(record)
                    if record["alt"] == number:
                        alt_records.append(record)
            except Exception as err:
                last_error = err
                continue

        if not main_records and not alt_records and last_error is not None:
            raise last_error

        if not main_records and not alt_records:
            result = {
                "status": "not_found",
                "phone": number,
                "Developer": "@anupam"
            }
        else:
            result = {
                "status": "success",
                "phone": number,
                "Data": {
                    "Main_Records": main_records,
                    "Alt_Records": alt_records
                },
                "Developer": "@anupam"
            }

        return result

    except Exception as e:
        print(f"[ERROR] Database query failed: {e}")
        return None

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python fetch_direct.py <PHONE_NUMBER>")
        print("Example: python fetch_direct.py 011100012027")
        sys.exit(1)

    phone = sys.argv[1]
    res = fetch_data_direct(phone)
    if res:
        print(json.dumps(res, indent=2, ensure_ascii=False))
