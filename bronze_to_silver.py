import csv
import io
import math
import re
import statistics
from collections import Counter
from datetime import date

from cosmos_store import load_csv_layer
from pipeline_common import (
    download_blob,
    get_blob_service_client,
    get_setting,
    get_source_blob_name,
    upload_blob,
)


INTEGER_COLUMNS = {"base_sales", "stock_availability", "demand"}
FLOAT_COLUMNS = {
    "marketing_effect",
    "seasonal_effect",
    "price",
    "discount",
    "competitor_price",
}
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
MISSING_MARKERS = {"", "na", "n/a", "null", "nan", "<na>"}


def standardize_column_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")


def parse_number(value: str | None, integer: bool) -> int | float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except ValueError:
        return None
    if not math.isfinite(number) or (integer and not number.is_integer()):
        return None
    return int(number) if integer else number


def parse_boolean(value: str | None) -> bool | None:
    if value is None:
        return None
    normalized = value.strip().lower()
    if normalized in {"true", "1", "yes"}:
        return True
    if normalized in {"false", "0", "no"}:
        return False
    return None


def impute_numeric(rows: list[dict[str, object]], column: str, integer: bool) -> int | float:
    observed = [row[column] for row in rows if row[column] is not None]
    if not observed:
        raise ValueError(f"Cannot impute {column}: the column has no valid numeric values.")
    median = statistics.median(observed)
    if integer:
        return math.floor(median + 0.5)
    return median


def format_value(value: object) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, float):
        return format(value, ".15g")
    return str(value)


def clean_csv(content: bytes) -> tuple[bytes, int, int, int]:
    text = content.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if not reader.fieldnames:
        raise ValueError("The Bronze CSV is missing a header row.")

    columns = [standardize_column_name(name) for name in reader.fieldnames]
    if any(not name for name in columns) or len(set(columns)) != len(columns):
        raise ValueError("CSV headers must be non-empty and unique after standardization.")
    missing_columns = REQUIRED_COLUMNS - set(columns)
    if missing_columns:
        raise ValueError(f"CSV is missing required columns: {', '.join(sorted(missing_columns))}")

    rows: list[dict[str, object]] = []
    dropped_rows = 0
    for row in reader:
        if None in row:
            raise ValueError(f"CSV row {reader.line_num} has more fields than the header.")
        values = {
            column: (row.get(source) or "").strip()
            for source, column in zip(reader.fieldnames, columns)
        }
        for column, value in values.items():
            if value.lower() in MISSING_MARKERS:
                values[column] = ""

        if not any(values.values()):
            dropped_rows += 1
            continue

        date_value = values["date"]
        product_id = values["product_id"]
        try:
            values["date"] = date.fromisoformat(date_value).isoformat()
        except ValueError:
            dropped_rows += 1
            continue
        if not product_id:
            dropped_rows += 1
            continue

        clean_row: dict[str, object] = dict(values)
        for column in INTEGER_COLUMNS:
            clean_row[column] = parse_number(values[column], integer=True)
        for column in FLOAT_COLUMNS:
            clean_row[column] = parse_number(values[column], integer=False)
        clean_row["public_holiday"] = parse_boolean(values["public_holiday"])
        rows.append(clean_row)

    if not rows:
        raise ValueError("No valid data rows remain after validation.")

    distinct_rows: list[dict[str, object]] = []
    seen_before_imputation: set[tuple[object, ...]] = set()
    duplicates_removed = 0
    for row in rows:
        signature = tuple(row[column] for column in columns)
        if signature in seen_before_imputation:
            duplicates_removed += 1
            continue
        seen_before_imputation.add(signature)
        distinct_rows.append(row)
    rows = distinct_rows

    for column in INTEGER_COLUMNS:
        replacement = impute_numeric(rows, column, integer=True)
        for row in rows:
            if row[column] is None:
                row[column] = replacement
    for column in FLOAT_COLUMNS:
        replacement = impute_numeric(rows, column, integer=False)
        for row in rows:
            if row[column] is None:
                row[column] = replacement

    observed_booleans = [row["public_holiday"] for row in rows if row["public_holiday"] is not None]
    if not observed_booleans:
        raise ValueError("Cannot impute public_holiday: the column has no valid boolean values.")
    boolean_mode = Counter(observed_booleans).most_common(1)[0][0]
    for row in rows:
        if row["public_holiday"] is None:
            row["public_holiday"] = boolean_mode

    categorical_columns = set(columns) - INTEGER_COLUMNS - FLOAT_COLUMNS - {
        "date",
        "product_id",
        "public_holiday",
    }
    for row in rows:
        for column in categorical_columns:
            if not row[column]:
                row[column] = "unknown"

    unique_rows: list[dict[str, object]] = []
    seen: set[tuple[object, ...]] = set()
    for row in rows:
        signature = tuple(row[column] for column in columns)
        if signature in seen:
            continue
        seen.add(signature)
        unique_rows.append(row)

    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for row in unique_rows:
        writer.writerow({column: format_value(row[column]) for column in columns})

    duplicates_removed += len(rows) - len(unique_rows)
    return output.getvalue().encode("utf-8"), len(unique_rows), dropped_rows, duplicates_removed


def main() -> None:
    service = get_blob_service_client()
    bronze_container = get_setting("AZURE_STORAGE_BRONZE_CONTAINER")
    silver_container = get_setting("AZURE_STORAGE_SILVER_CONTAINER")
    blob_name = get_source_blob_name()

    bronze_data = download_blob(service, bronze_container, blob_name)
    silver_data, row_count, dropped_rows, duplicates_removed = clean_csv(bronze_data)
    size = upload_blob(service, silver_container, blob_name, silver_data)
    cosmos_documents = load_csv_layer("silver", silver_data, blob_name)
    print(
        f"Created Silver blob {blob_name} in {silver_container}: {row_count} rows, "
        f"{dropped_rows} invalid/empty rows dropped, {duplicates_removed} duplicates removed "
        f"({size} bytes); loaded {cosmos_documents} Cosmos items."
    )


if __name__ == "__main__":
    main()
