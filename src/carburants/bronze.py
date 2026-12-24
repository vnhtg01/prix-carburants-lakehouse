"""Couche Bronze : copie brute et horodatée de la source officielle."""
from datetime import datetime, timezone

import requests

from . import config, storage


def extract_to_bronze() -> str:
    resp = requests.get(config.SOURCE_PARQUET_URL, timeout=(10, 120))
    resp.raise_for_status()

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    key = f"{config.S3_PREFIX}/bronze/flux_instantane_{ts}.parquet"
    bucket = storage.ensure_bucket()
    storage.client().put_object(Bucket=bucket, Key=key, Body=resp.content)
    print(f"[bronze] {len(resp.content)} octets -> s3://{bucket}/{key}")
    return key
