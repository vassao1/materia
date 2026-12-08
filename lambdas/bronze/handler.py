import base64
import io
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger()
logger.setLevel(logging.INFO)

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "materia-lakehouse-bronze")

EVENT_SCHEMA = pa.schema(
    [
        ("timestamp", pa.int64()),
        ("wiki", pa.string()),
        ("title", pa.string()),
        ("user", pa.string()),
        ("is_bot", pa.bool_()),
        ("bytes_diff", pa.int64()),
        ("event_type", pa.string()),
    ])

def get_s3_client():
    endpoint_url = os.getenv("AWS_ENDPOINT_URL")
    return boto3.client("s3", endpoint_url=endpoint_url)

def decode_kinesis_records(records: list[dict]) -> list[dict]:
    events = []
    for record in records:
        raw_b64 = record["kinesis"]["data"]
        payload = base64.b64decode(raw_b64).decode("utf-8")
        events.append(json.loads(payload))
    return events

def build_parquet_bytes(events: list[dict]) -> bytes:
    table = pa.Table.from_pylist(events, schema=EVENT_SCHEMA)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    return buffer.getvalue()

def build_s3_key() -> str:
    now = datetime.now(timezone.utc)
    return (
        f"edits/year={now.year:04d}/month={now.month:02d}"
        f"/day={now.day:02d}/hour={now.hour:02d}"
        f"/batch_{uuid.uuid4().hex}.parquet"
    )

def lambda_handler(event: dict, context) -> dict:
    records = event.get("Records", [])
    
    if not records:
        logger.info("lote vazio recebido.")
        return {"status": "empty",
        "count": 0}
    
    events = decode_kinesis_records(records)
    parquet_bytes = build_parquet_bytes(events)
    s3_key = build_s3_key()

    s3 = get_s3_client()
    s3.put_object(
        Bucket=BRONZE_BUCKET,
        Key=s3_key,
        Body=parquet_bytes,
    )

    logger.info("gravado s3://%s/%s (%d eventos, %d bytes)", BRONZE_BUCKET, s3_key, len(events), len(parquet_bytes))

    return {
        "status": "ok",
        "count": len(events),
        "key": s3_key
    }