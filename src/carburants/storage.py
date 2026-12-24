"""Accès au stockage objet S3 / MinIO."""
import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from . import config


def client():
    # boto3 lit lui-même AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY et AWS_SESSION_TOKEN
    return boto3.client(
        "s3",
        endpoint_url=config.s3_endpoint(),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )


def ensure_bucket() -> str:
    """Créer le bucket s'il n'existe pas (cas local ; sur Onyxia il existe déjà)."""
    s3, bucket = client(), config.s3_bucket()
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise
        s3.create_bucket(Bucket=bucket)
    return bucket


def upload_spark_output(local_dir: str, key: str) -> str:
    """Publier l'unique fichier Parquet écrit par Spark sous une clé lisible."""
    part = next(Path(local_dir).glob("*.parquet"))
    client().upload_file(str(part), config.s3_bucket(), key)
    return key
