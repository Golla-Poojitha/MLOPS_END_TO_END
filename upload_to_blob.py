import argparse
import os
from pathlib import Path

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv


PROJECT_DIR = Path(__file__).resolve().parent


def main() -> None:
    load_dotenv(PROJECT_DIR / ".env")

    parser = argparse.ArgumentParser(description="Upload a CSV file to Azure Blob Storage.")
    parser.add_argument(
        "csv_file",
        nargs="?",
        type=Path,
        default=PROJECT_DIR / "demand_forecasting_data.csv",
        help="CSV file to upload (default: demand_forecasting_data.csv in this folder)",
    )
    parser.add_argument(
        "--blob-name",
        help="Name to use for the uploaded blob (default: the CSV filename)",
    )
    args = parser.parse_args()

    csv_path = args.csv_file.resolve()
    if not csv_path.is_file():
        parser.error(f"CSV file not found: {csv_path}")

    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    container_name = os.getenv("AZURE_STORAGE_CONTAINER")
    if not connection_string or not container_name:
        parser.error(
            "Set AZURE_STORAGE_CONNECTION_STRING and AZURE_STORAGE_CONTAINER in .env."
        )

    service_client = BlobServiceClient.from_connection_string(connection_string)
    container_client = service_client.get_container_client(container_name)
    try:
        container_client.create_container()
    except ResourceExistsError:
        pass

    blob_name = args.blob_name or csv_path.name
    blob_client = container_client.get_blob_client(blob_name)
    with csv_path.open("rb") as csv_file:
        blob_client.upload_blob(csv_file, overwrite=True)

    blob_size = blob_client.get_blob_properties().size
    print(
        f"Uploaded {csv_path.name} to container {container_name} "
        f"as {blob_name} ({blob_size} bytes)."
    )


if __name__ == "__main__":
    main()
