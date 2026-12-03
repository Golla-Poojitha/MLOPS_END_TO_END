import csv
import io
import math
from collections import Counter

from cosmos_store import load_csv_layer
from pipeline_common import (
    download_blob,
    get_blob_service_client,
    get_setting,
    get_source_blob_name,
    upload_blob,
)


FLOAT_COLUMNS = (
    "marketing_effect",
    "seasonal_effect",
    "price",
    "discount",
    "competitor_price",
    "stock_availability",
)
REQUIRED_COLUMNS = {
    "date",
    "product_id",
    "base_sales",
    "marketing_campaign",
    "marketing_effect",
    "seasonal_trend",
    "seasonal_effect",
    "price",
    "discount",
    "competitor_price",
    "stock_availability",
    "public_holiday",
    "demand",
}


def number(value: str, row_number: int, column: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        raise ValueError(f"Silver row {row_number} has invalid {column}: {value!r}.") from error
    if not math.isfinite(parsed):
        raise ValueError(f"Silver row {row_number} has non-finite {column}.")
    return parsed


def integer(value: str, row_number: int, column: str) -> int:
    parsed = number(value, row_number, column)
    if not parsed.is_integer():
        raise ValueError(f"Silver row {row_number} has non-integer {column}: {value!r}.")
    return int(parsed)


def most_common(values: Counter[str]) -> str:
    return min(values, key=lambda value: (-values[value], value))


def aggregate_csv(content: bytes) -> tuple[bytes, int, int]:
    reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig"), newline=""))
    if not reader.fieldnames:
        raise ValueError("The Silver CSV is missing a header row.")
    missing_columns = REQUIRED_COLUMNS - set(reader.fieldnames)
    if missing_columns:
        raise ValueError(f"Silver CSV is missing columns: {', '.join(sorted(missing_columns))}")

    groups: dict[tuple[str, str], dict[str, object]] = {}
    source_rows = 0
    for row_number, row in enumerate(reader, start=2):
        source_rows += 1
        date_value = row["date"]
        product_id = row["product_id"]
        if not date_value or not product_id:
            raise ValueError(f"Silver row {row_number} is missing its date or product_id.")

        key = (date_value, product_id)
        group = groups.setdefault(
            key,
            {
                "count": 0,
                "base_sales": 0,
                "demand": 0,
                "float_sums": {column: 0.0 for column in FLOAT_COLUMNS},
                "marketing_campaigns": Counter(),
                "seasonal_trends": Counter(),
                "public_holiday": False,
            },
        )
        group["count"] += 1
        group["base_sales"] += integer(row["base_sales"], row_number, "base_sales")
        group["demand"] += integer(row["demand"], row_number, "demand")
        for column in FLOAT_COLUMNS:
            group["float_sums"][column] += number(row[column], row_number, column)
        group["marketing_campaigns"][row["marketing_campaign"] or "unknown"] += 1
        group["seasonal_trends"][row["seasonal_trend"] or "unknown"] += 1
        holiday = row["public_holiday"].strip().lower()
        if holiday not in {"true", "false"}:
            raise ValueError(f"Silver row {row_number} has invalid public_holiday: {holiday!r}.")
        group["public_holiday"] = group["public_holiday"] or holiday == "true"

    if not source_rows:
        raise ValueError("Silver CSV has no data rows.")

    columns = [
        "date",
        "product_id",
        "base_sales",
        "marketing_campaign",
        "marketing_effect",
        "seasonal_trend",
        "seasonal_effect",
        "price",
        "discount",
        "competitor_price",
        "stock_availability",
        "public_holiday",
        "demand",
    ]
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for (date_value, product_id), group in sorted(groups.items()):
        count = group["count"]
        averages = {
            column: format(group["float_sums"][column] / count, ".15g")
            for column in FLOAT_COLUMNS
        }
        writer.writerow(
            {
                "date": date_value,
                "product_id": product_id,
                "base_sales": group["base_sales"],
                "marketing_campaign": most_common(group["marketing_campaigns"]),
                "marketing_effect": averages["marketing_effect"],
                "seasonal_trend": most_common(group["seasonal_trends"]),
                "seasonal_effect": averages["seasonal_effect"],
                "price": averages["price"],
                "discount": averages["discount"],
                "competitor_price": averages["competitor_price"],
                "stock_availability": averages["stock_availability"],
                "public_holiday": str(group["public_holiday"]).lower(),
                "demand": group["demand"],
            }
        )

    return output.getvalue().encode("utf-8"), len(groups), source_rows


def main() -> None:
    service = get_blob_service_client()
    silver_container = get_setting("AZURE_STORAGE_SILVER_CONTAINER")
    gold_container = get_setting("AZURE_STORAGE_GOLD_CONTAINER")
    blob_name = get_source_blob_name()

    silver_data = download_blob(service, silver_container, blob_name)
    gold_data, group_count, source_rows = aggregate_csv(silver_data)
    size = upload_blob(service, gold_container, blob_name, gold_data)
    cosmos_documents = load_csv_layer("gold", gold_data, blob_name)
    print(
        f"Created Gold blob {blob_name} in {gold_container}: {source_rows} Silver rows "
        f"aggregated into {group_count} date/product rows ({size} bytes); "
        f"loaded {cosmos_documents} Cosmos items."
    )


if __name__ == "__main__":
    main()
