import csv
import hashlib
import io
import math
import os
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any

from azure.cosmos import CosmosClient, PartitionKey
from dotenv import load_dotenv


PROJECT_DIR = Path(__file__).resolve().parent
PARTITION_KEY_PATH = "/source_blob"
BATCH_SIZE = 100
MAX_IN_FLIGHT_BATCHES = 8
LAYER_SETTINGS = {
    "bronze": "COSMOS_BRONZE_CONTAINER",
    "silver": "COSMOS_SILVER_CONTAINER",
    "gold": "COSMOS_GOLD_CONTAINER",
}
INTEGER_COLUMNS = {"base_sales", "stock_availability", "demand"}
FLOAT_COLUMNS = {
    "marketing_effect",
    "seasonal_effect",
    "price",
    "discount",
    "competitor_price",
}
GOLD_FLOAT_COLUMNS = FLOAT_COLUMNS | {"stock_availability"}


def _cosmos_settings() -> tuple[str, str, str, dict[str, str]]:
    load_dotenv(PROJECT_DIR / ".env")
    endpoint = os.getenv("COSMOS_ENDPOINT")
    key = os.getenv("COSMOS_KEY")
    database_name = os.getenv("COSMOS_DATABASE")
    containers = {layer: os.getenv(setting) for layer, setting in LAYER_SETTINGS.items()}
    if not endpoint or not key or not database_name or any(not name for name in containers.values()):
        raise RuntimeError(
            "Set COSMOS_ENDPOINT, COSMOS_KEY, COSMOS_DATABASE, and all Cosmos container "
            "names in .env."
        )
    return endpoint, key, database_name, containers


def _cosmos_client(endpoint: str, key: str) -> CosmosClient:
    return CosmosClient(endpoint, credential=key)


def ensure_cosmos_resources() -> None:
    endpoint, key, database_name, containers = _cosmos_settings()
    with _cosmos_client(endpoint, key) as client:
        database = client.create_database_if_not_exists(id=database_name)
        for container_name in containers.values():
            database.create_container_if_not_exists(
                id=container_name,
                partition_key=PartitionKey(path=PARTITION_KEY_PATH),
            )


def _typed_value(layer: str, column: str, value: str | None) -> Any:
    if value is None or value == "":
        return None
    if layer == "bronze":
        return value
    if column in INTEGER_COLUMNS and not (
        layer == "gold" and column == "stock_availability"
    ):
        number = float(value)
        if not math.isfinite(number) or not number.is_integer():
            raise ValueError(f"{column} must be a finite integer, got {value!r}.")
        return int(number)
    if column in FLOAT_COLUMNS or (layer == "gold" and column in GOLD_FLOAT_COLUMNS):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"{column} must be finite, got {value!r}.")
        return number
    if column == "public_holiday":
        normalized = value.strip().lower()
        if normalized not in {"true", "false"}:
            raise ValueError(f"public_holiday must be true or false, got {value!r}.")
        return normalized == "true"
    return value


def _document_id(blob_name: str, row_number: int) -> str:
    source_hash = hashlib.sha256(blob_name.encode("utf-8")).hexdigest()
    return f"{source_hash}-{row_number}"


def _upsert_batch(container: Any, documents: list[dict[str, Any]], source_blob: str) -> None:
    if not documents:
        return
    operations = [("upsert", (document,)) for document in documents]
    container.execute_item_batch(operations, partition_key=source_blob)


def _remove_stale_documents(container: Any, source_blob: str, row_count: int) -> None:
    existing = container.query_items(
        query="SELECT c.id, c.row_number FROM c WHERE c.source_blob = @source_blob",
        parameters=[{"name": "@source_blob", "value": source_blob}],
        partition_key=source_blob,
    )
    for document in existing:
        if document["row_number"] > row_count:
            container.delete_item(item=document["id"], partition_key=source_blob)


def load_csv_layer(layer: str, content: bytes, source_blob: str) -> int:
    if layer not in LAYER_SETTINGS:
        raise ValueError(f"Unsupported Cosmos layer: {layer}.")

    text = content.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if not reader.fieldnames or any(not name for name in reader.fieldnames):
        raise ValueError(f"{layer.title()} CSV must contain a non-empty header row.")
    if len(set(reader.fieldnames)) != len(reader.fieldnames):
        raise ValueError(f"{layer.title()} CSV contains duplicate column names.")

    endpoint, key, database_name, containers = _cosmos_settings()
    container_name = containers[layer]
    source_hash = hashlib.sha256(source_blob.encode("utf-8")).hexdigest()
    documents: list[dict[str, Any]] = []
    row_count = 0

    with _cosmos_client(endpoint, key) as client:
        database = client.create_database_if_not_exists(id=database_name)
        container = database.create_container_if_not_exists(
            id=container_name,
            partition_key=PartitionKey(path=PARTITION_KEY_PATH),
        )
        pending: list[Future[None]] = []
        with ThreadPoolExecutor(max_workers=MAX_IN_FLIGHT_BATCHES) as executor:
            for row_count, row in enumerate(reader, start=1):
                if None in row:
                    raise ValueError(
                        f"{layer.title()} CSV row {reader.line_num} has extra fields."
                    )
                data = {
                    column: _typed_value(layer, column, value)
                    for column, value in row.items()
                }
                documents.append(
                    {
                        "id": f"{source_hash}-{row_count}",
                        "source_blob": source_blob,
                        "row_number": row_count,
                        "data": data,
                    }
                )
                if len(documents) == BATCH_SIZE:
                    pending.append(
                        executor.submit(_upsert_batch, container, documents, source_blob)
                    )
                    documents = []
                    if len(pending) >= MAX_IN_FLIGHT_BATCHES:
                        pending.pop(0).result()

            if documents:
                pending.append(executor.submit(_upsert_batch, container, documents, source_blob))
            for future in pending:
                future.result()

        _remove_stale_documents(container, source_blob, row_count)

    return row_count
