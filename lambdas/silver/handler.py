import io
import logging
import os
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SILVER_BUCKET = os.getenv("SILVER_BUCKET", "materia-lakehouse-silver")

SILVER_SCHEMA = pa.schema([
    ("timestamp", pa.int64()),
    ("event_time_utc", pa.timestamp("s", tz="UTC")),
    ("wiki", pa.string()),
    ("wiki_project", pa.string()),
    ("title", pa.string()),
    ("user", pa.string()),
    ("is_bot", pa.bool_()),
    ("event_type", pa.string()),
    ("bytes_diff", pa.int64()),
    ("edit_size", pa.string()),
    ("edit_direction", pa.string()),
    ("is_potential_vandalism", pa.bool_()),
])


def get_s3_client():
    endpoint_url = os.getenv("AWS_ENDPOINT_URL")
    return boto3.client("s3", endpoint_url=endpoint_url)


def classify_edit_size(bytes_diff: int) -> str:
    size = abs(bytes_diff)
    if size < 100:
        return "small"
    if size < 1000:
        return "medium"
    if size < 10000:
        return "large"
    return "massive"


def classify_direction(bytes_diff: int) -> str:
    if bytes_diff > 0:
        return "addition"
    if bytes_diff < 0:
        return "deletion"
    return "neutral"


def classify_wiki_project(wiki: str) -> str:
    special = {
        "commonswiki": "commons",
        "wikidatawiki": "wikidata",
        "metawiki": "meta",
    }
    if wiki in special:
        return special[wiki]

    for suffix in ("wikisource", "wiktionary", "wikiquote", "wikibooks", "wikinews", "wikivoyage"):
        if wiki.endswith(suffix):
            return suffix

    if wiki.endswith("wiki"):
        return "wikipedia"

    return "other"


def transform_rows(rows: list[dict]) -> list[dict]:
    seen = set()
    cleaned = []

    for row in rows:
        ts = row.get("timestamp")
        wiki = row.get("wiki")
        if ts is None or not wiki:
            continue

        dedup_key = (ts, wiki, row.get("title", ""), row.get("user", ""), row.get("bytes_diff", 0))
        if dedup_key in seen:
            continue
        seen.add(dedup_key)

        bytes_diff = int(row.get("bytes_diff") or 0)
        is_bot = bool(row.get("is_bot", False))

        cleaned.append({
            "timestamp": int(ts),
            "event_time_utc": datetime.fromtimestamp(int(ts), tz=timezone.utc),
            "wiki": wiki,
            "wiki_project": classify_wiki_project(wiki),
            "title": row.get("title", ""),
            "user": row.get("user", ""),
            "is_bot": is_bot,
            "event_type": row.get("event_type", "edit"),
            "bytes_diff": bytes_diff,
            "edit_size": classify_edit_size(bytes_diff),
            "edit_direction": classify_direction(bytes_diff),
            "is_potential_vandalism": (not is_bot) and (bytes_diff <= -5000),
        })

    return cleaned


def lambda_handler(event: dict, context) -> dict:
    s3 = get_s3_client()
    processed_files = 0

    for record in event.get("Records", []):
        source_bucket = record["s3"]["bucket"]["name"]
        source_key = unquote_plus(record["s3"]["object"]["key"])

        if not source_key.endswith(".parquet"):
            continue

        obj = s3.get_object(Bucket=source_bucket, Key=source_key)
        bronze_table = pq.read_table(io.BytesIO(obj["Body"].read()))
        bronze_rows = bronze_table.to_pylist()

        silver_rows = transform_rows(bronze_rows)
        if not silver_rows:
            logger.info("Arquivo %s sem registros válidos após limpeza.", source_key)
            continue

        silver_table = pa.Table.from_pylist(silver_rows, schema=SILVER_SCHEMA)
        buffer = io.BytesIO()
        pq.write_table(silver_table, buffer, compression="snappy")
        parquet_bytes = buffer.getvalue()

        s3.put_object(
            Bucket=SILVER_BUCKET,
            Key=source_key,
            Body=parquet_bytes,
        )

        processed_files += 1
        logger.info(
            "Silver gravado: s3://%s/%s (%d -> %d eventos)",
            SILVER_BUCKET,
            source_key,
            len(bronze_rows),
            len(silver_rows),
        )

    return {"status": "ok", "files_processed": processed_files}