from functools import lru_cache

from huggingface_hub import HfFileSystem


@lru_cache(maxsize=1)
def get_bucket_parquet_urls(bucket: str, token: str = "", parquet_file: str = "users_data.parquet"):
    """Return the direct URL for a parquet file at a Hugging Face bucket path."""
    fs = HfFileSystem(token=token or None)
    path = f"buckets/{bucket}/{parquet_file.lstrip('/')}"
    if not fs.exists(path):
        raise FileNotFoundError(f"Hugging Face bucket file not found: {bucket}/{parquet_file}")
    return [fs.url(path)]
