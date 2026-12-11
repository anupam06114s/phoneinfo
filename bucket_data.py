import os
import time
from functools import lru_cache

from huggingface_hub import HfFileSystem


@lru_cache(maxsize=1)
def get_bucket_parquet_urls(bucket: str, token: str = ""):
    """List public/private Hugging Face bucket parquet files and return direct resolve URLs."""
    fs = HfFileSystem(token=token or None)
    prefix = f"buckets/{bucket}/data"
    paths = fs.glob(f"{prefix}/**/*.parquet")
    if not paths:
        return []

    # Buckets expose files below /resolve/data/<path>, while HfFileSystem returns hf:// paths.
    urls = [fs.url(path) for path in sorted(paths)]
    return urls
