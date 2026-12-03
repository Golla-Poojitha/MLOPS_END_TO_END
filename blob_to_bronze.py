from pipeline_common import (
    download_blob,
    get_blob_service_client,
    get_setting,
    get_source_blob_name,
    upload_blob,
)
from cosmos_store import load_csv_layer


def main() -> None:
    service = get_blob_service_client()
    source_container = get_setting("AZURE_STORAGE_CONTAINER")
    bronze_container = get_setting("AZURE_STORAGE_BRONZE_CONTAINER")
    blob_name = get_source_blob_name()

    raw_data = download_blob(service, source_container, blob_name)
    size = upload_blob(service, bronze_container, blob_name, raw_data)
    cosmos_documents = load_csv_layer("bronze", raw_data, blob_name)
    print(
        f"Copied raw blob {blob_name} from {source_container} to "
        f"{bronze_container} ({size} bytes) and loaded {cosmos_documents} Cosmos items."
    )


if __name__ == "__main__":
    main()
