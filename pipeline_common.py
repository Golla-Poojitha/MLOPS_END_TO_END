import os
from pathlib import Path

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv


PROJECT_DIR = Path(__file__).resolve().parent


def get_blob_service_client() -> BlobServiceClient:
    load_dotenv(PROJECT_DIR / ".env")
    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not connection_string:
        raise RuntimeError("AZURE_STORAGE_CONNECTION_STRING is missing from .env.")
    return BlobServiceClient.from_connection_string(connection_string)


def get_setting(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} is missing from .env.")
    return value


def get_source_blob_name() -> str:
    return os.getenv("SOURCE_BLOB_NAME", "demand_forecasting_data.csv")


def download_blob(service: BlobServiceClient, container_name: str, blob_name: str) -> bytes:
    blob = service.get_container_client(container_name).get_blob_client(blob_name)
    return blob.download_blob().readall()


def upload_blob(
    service: BlobServiceClient,
    container_name: str,
    blob_name: str,
    content: bytes,
) -> int:
    container = service.get_container_client(container_name)
    try:
        container.create_container()
    except ResourceExistsError:
        pass

    blob = container.get_blob_client(blob_name)
    blob.upload_blob(content, overwrite=True)
    return blob.get_blob_properties().size
