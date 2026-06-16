from __future__ import annotations

from io import BytesIO
from typing import BinaryIO

from minio import Minio
from minio.error import S3Error

from src.utils.config import get_settings


def get_minio_client() -> Minio:
    settings = get_settings()
    return Minio(
        endpoint=settings.minio_endpoint,
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        secure=settings.minio_secure,
    )


def ensure_bucket_exists(bucket_name: str | None = None) -> str:
    settings = get_settings()
    bucket = bucket_name or settings.minio_bucket
    client = get_minio_client()
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    return bucket


def object_exists(object_path: str, bucket_name: str | None = None) -> bool:
    settings = get_settings()
    bucket = bucket_name or settings.minio_bucket
    client = get_minio_client()
    try:
        stat = client.stat_object(bucket, object_path)
        return stat.size > 0
    except S3Error as error:
        if error.code in {"NoSuchKey", "NoSuchBucket", "NoSuchObject"}:
            return False
        raise


def upload_object(data: bytes | BinaryIO, object_path: str, bucket_name: str | None = None) -> int:
    bucket = ensure_bucket_exists(bucket_name)
    client = get_minio_client()

    if isinstance(data, bytes):
        stream = BytesIO(data)
        length = len(data)
    else:
        stream = data
        current_position = stream.tell()
        stream.seek(0, 2)
        length = stream.tell()
        stream.seek(current_position)

    client.put_object(
        bucket,
        object_path,
        stream,
        length=length,
        content_type="text/csv",
    )
    return length


def read_object(object_path: str, bucket_name: str | None = None) -> bytes:
    settings = get_settings()
    bucket = bucket_name or settings.minio_bucket
    client = get_minio_client()
    response = client.get_object(bucket, object_path)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()
