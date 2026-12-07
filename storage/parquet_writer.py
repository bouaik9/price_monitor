"""
Flushes each micro-batch as a compressed Parquet file into S3/MinIO,
partitioned by date and retailer (Hive-style paths) so downstream analytics
(Athena, DuckDB, Spark, or Polars itself with scan_parquet + hive partitioning)
can prune partitions instead of scanning the whole history.

Each flush is a new small file rather than appending to one giant file —
object stores don't support in-place append, and small immutable files per
batch (compacted later by a periodic job) is the standard pattern for
streaming writes to S3.
"""
import io
import uuid
from datetime import datetime, timezone

import polars as pl
import boto3

from config import S3_ENDPOINT_URL, S3_BUCKET, S3_ACCESS_KEY, S3_SECRET_KEY


class ParquetWriter:
    def __init__(self):
        self._s3 = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT_URL,
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
        )
        self._ensure_bucket()

    def _ensure_bucket(self):
        existing = [b["Name"] for b in self._s3.list_buckets().get("Buckets", [])]
        if S3_BUCKET not in existing:
            self._s3.create_bucket(Bucket=S3_BUCKET)

    async def append(self, df: pl.DataFrame) -> None:
        """Writes one file per (retailer, date) partition present in this batch."""
        now = datetime.now(timezone.utc)
        date_str = now.strftime("%Y-%m-%d")

        for retailer, sub_df in df.group_by("retailer"):
            retailer_name = retailer[0] if isinstance(retailer, tuple) else retailer
            buf = io.BytesIO()
            sub_df.write_parquet(buf, compression="zstd")
            buf.seek(0)

            key = (
                f"retailer={retailer_name}/date={date_str}/"
                f"batch-{now.strftime('%H%M%S')}-{uuid.uuid4().hex[:8]}.parquet"
            )
            self._s3.upload_fileobj(buf, S3_BUCKET, key)

    def read_history(self, retailer: str | None = None) -> pl.LazyFrame:
        """Example of reading the partitioned history back for analytics.
        Uses Polars' native S3 support via fsspec/hive-partitioning."""
        path = f"s3://{S3_BUCKET}/"
        if retailer:
            path += f"retailer={retailer}/"
        return pl.scan_parquet(
            path + "**/*.parquet",
            hive_partitioning=True,
            storage_options={
                "aws_endpoint_url": S3_ENDPOINT_URL,
                "aws_access_key_id": S3_ACCESS_KEY,
                "aws_secret_access_key": S3_SECRET_KEY,
            },
        )
