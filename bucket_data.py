from functools import lru_cache
from urllib.parse import quote

from huggingface_hub import HfFileSystem


@lru_cache(maxsize=1)
def get_bucket_parquet_urls(bucket: str, token: str = "", parquet_file: str = "users_data.parquet"):
    """Resolve parquet files from a Hugging Face bucket and return HTTP URLs."""
    fs = HfFileSystem(token=token or None)
    parquet_file = parquet_file.lstrip("/")

    try:
        all_paths = fs.glob(f"buckets/{bucket}/**/*.parquet")
    except Exception:
        all_paths = []

    if all_paths:
        wanted_suffixes = (
            f"/{parquet_file}",
            f"/data/{parquet_file}",
        )
        matches = [
            path for path in all_paths
            if path.endswith(wanted_suffixes) or path.rsplit("/", 1)[-1] == parquet_file
        ]
        if matches:
            return [fs.url(path) for path in sorted(matches)]

        # Fall back to all parquet files when the configured name is not present.
        return [fs.url(path) for path in sorted(all_paths)]

    # Listing can fail transiently. In that case use the direct bucket resolve URL
    # for the configured file instead of failing before DuckDB can try it.
    return [
        f"https://huggingface.co/buckets/{quote(bucket, safe='/')}/resolve/"
        f"{quote(parquet_file, safe='/')}"
    ]
