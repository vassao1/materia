import json
import logging
import os
import time

import boto3
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)
WIKI_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "MateriaWikiLakehouse/1.0 (local-dev; bernardo.bazareli@gmail.com)"

KINESIS_STREAM_NAME = os.getenv("KINESIS_STREAM_NAME", "materia-events-stream")
LOCALSTACK_ENDPOINT = os.getenv("LOCALSTACK_ENDPOINT", "http://localhost:4566")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))

def get_kinesis_client():
    return boto3.client(
        "kinesis",
        endpoint_url=LOCALSTACK_ENDPOINT,
        region_name=AWS_REGION,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
    )

def parse_event(line: str) -> dict | None:
    if not line or not line.startswith("data: "):
        return None
    
    try:
        raw_event = json.loads(line.removeprefix("data: "))
    except json.JSONDecodeError:
        return None
    
    if raw_event.get("type") not in ("edit", "new"):
        return None
    
    length = raw_event.get("length") or {}
    new_len = length.get("new") or 0
    old_len = length.get("old") or 0

    return {
        "timestamp": raw_event.get("timestamp"),
        "wiki": raw_event.get("wiki", "unknown"),
        "title": raw_event.get("title", ""),
        "user": raw_event.get("user", ""),
        "is_bot": bool(raw_event.get("bot",False)),
        "bytes_diff": new_len - old_len,
        "event_type": raw_event.get("type")
    }

def send_batch(kinesis_client, batch: list[dict]) -> None:
    if not batch:
        return
    
    records = [
        {
            "Data": json.dumps(event).encode("utf-8"),
            "PartitionKey": event["wiki"],
        }
        for event in batch
    ]

    response = kinesis_client.put_records(
        StreamName=KINESIS_STREAM_NAME,
        Records=records,
    )

    failed = response.get("FailedRecordCount", 0)
    sent = len(batch) - failed

    if failed > 0:
        logger.warning("lote enviado com falhas: %d ok, %d falharam", sent, failed)
    else:
        logger.info("lote enviado com sucesso: %d eventos -> %s", sent, KINESIS_STREAM_NAME)

def main() -> None:
    kinesis = get_kinesis_client()
    headers = {"User-Agent": USER_AGENT}
    batch: list[dict] = []
    backoff = 1

    try:
        while True:
            try:
                logger.info("conectando ao stream do wikimedia")
                with requests.get(
                    WIKI_STREAM_URL,
                    headers=headers,
                    stream=True,
                    timeout=(10, 60),
                ) as response:
                    response.raise_for_status()
                    logger.info("conectado, aguardando eventos")
                    backoff = 1

                    for line in response.iter_lines(decode_unicode=True):
                        event = parse_event(line)
                        if event is None:
                            continue

                        batch.append(event)

                        if len(batch) >= BATCH_SIZE:
                            send_batch(kinesis, batch)
                            batch.clear()

            except requests.RequestException as err:
                logger.warning("conexão perdida (%s). Reconectando em %ds...", err, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 30)

    except KeyboardInterrupt:
        logger.info("interrompido pelo usuário, enviando %d eventos restantes", len(batch))
        send_batch(kinesis, batch)
        logger.info("producer encerrado")

if __name__ == "__main__":
    main()