# MLOPS_END_TO_END

A local-first CSV ingestion and processing pipeline built with FastAPI, Azure Blob Storage, the Bronze/Silver/Gold medallion pattern, and Azure Cosmos DB. The current `.env` configuration targets the Azurite and Cosmos DB Docker emulators. The same application can target Azure services by changing the connection settings in `.env`.

## Architecture

![Data pipeline architecture](./architecture.svg)

1. A user with the `UPLOADER` role uploads a CSV to the raw Blob Storage container.
2. A `DATA_ENGINEER` triggers ingestion, copying the source file unchanged to the Bronze Blob container and loading Bronze row documents into Cosmos DB.
3. The engineer runs the Silver transformation. It cleans and standardizes the Bronze CSV, stores the Silver CSV in Blob Storage, and loads typed Silver documents into Cosmos DB.
4. The engineer runs the Gold transformation. It aggregates by date and product, stores the Gold CSV in Blob Storage, and loads typed Gold documents into Cosmos DB.
5. Analysts read Silver and Gold through the paginated API. The `/data/{layer}` API reads from Blob Storage; Cosmos DB is the processed-data sink.

The API provisions the configured Cosmos DB and layer containers at startup. The CLI stage scripts also provision the required Cosmos container when they run.

### Pipeline flow

The complete pipeline combines file upload, medallion transformations, monitoring, and the forecast-serving layer.

#### 1. Upload and monitoring

Users upload training, store, oil, holiday, and transaction CSVs through FastAPI. Each upload creates a run ID and writes the raw file to Azure Blob Storage. Prometheus scrapes API and worker metrics every 15 seconds, while Grafana displays container CPU and memory and Grafana layer usage panels.

![Pipeline upload and monitoring overview](./assets/pipeline-overview.png)

#### 2. Bronze ingestion

The Bronze worker reads and normalizes the source tables, performs cleaning, validation, exploratory data analysis, and correlation screening, and produces cleaned rows in the Bronze Blob container. It also writes curated documents to Cosmos DB and creates the Bronze completion report.

![Bronze ingestion pipeline](./assets/pipeline-bronze.png)

#### 3. Silver transformation

The Silver worker reads the Bronze data and context, creates daily store-family features and causal labels, and writes the Silver Blob and Cosmos DB layers. The chronological split, tuning, PCA comparison, and XGBoost training stage use these features to train candidate forecast models.

![Silver feature and model training pipeline](./assets/pipeline-silver.png)

#### 4. Gold forecasting

The final stage stores Gold metrics, forecasts, and insights in Cosmos DB and the Gold layer. Versioned model and forecast artifacts are written to a model-artifacts Blob container. The updated active model is reflected in `active_model.json`, which is then exposed through the FastAPI forecasting API and static dashboard.

![Gold forecasting and serving pipeline](./assets/pipeline-gold.png)

## Project contents

| Path | Purpose |
| --- | --- |
| [`app/main.py`](./app/main.py) | FastAPI routes, authentication dependencies, RBAC checks, upload, read, and processing endpoints |
| [`app/rbac.py`](./app/rbac.py) | Role and permission definitions |
| [`app/database.py`](./app/database.py) | SQLite user store and bootstrap administrator |
| [`app/security.py`](./app/security.py) | JWT creation and password hashing/verification |
| [`app/schemas.py`](./app/schemas.py) | Request and response models |
| [`upload_to_blob.py`](./upload_to_blob.py) | Upload a local CSV to the raw Blob container |
| [`blob_to_bronze.py`](./blob_to_bronze.py) | Copy the raw Blob to Bronze and load Bronze into Cosmos DB |
| [`bronze_to_silver.py`](./bronze_to_silver.py) | Clean Bronze data, write Silver, and load Silver into Cosmos DB |
| [`silver_to_gold.py`](./silver_to_gold.py) | Aggregate Silver data, write Gold, and load Gold into Cosmos DB |
| [`pipeline_common.py`](./pipeline_common.py) | Shared Blob Storage configuration and operations |
| [`cosmos_store.py`](./cosmos_store.py) | Cosmos DB provisioning, typed document writes, and stale-row cleanup |
| [`requirements.txt`](./requirements.txt) | Python dependencies |
| [`.env.example`](./.env.example) | Emulator configuration template |
| `.env` | Local service and application configuration; ignored by Git |

## Prerequisites

- Python 3.10 or later
- Docker Desktop
- PowerShell (commands below use Windows paths)

### Start local emulators

Check whether the emulators are already running before starting new containers:

```powershell
docker ps
```

If Azurite or Cosmos DB is not running, start it:

```powershell
docker run -d --name data-pipeline-azurite -p 10000:10000 mcr.microsoft.com/azure-storage/azurite
docker run -d --name data-pipeline-cosmos -p 8081:8081 -p 8080:8080 -p 1234:1234 mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-latest --protocol http
```

Azurite's Blob endpoint is `http://localhost:10000`. Cosmos DB's API endpoint is `http://localhost:8081`; its Data Explorer is at `http://localhost:1234`. The Cosmos emulator readiness endpoint is `http://localhost:8080/ready`.

The Cosmos Linux vNext emulator does not enforce authentication. `COSMOS_KEY` is still present in `.env` because the SDK requires a credential value; this emulator value is for local development only.

### Prepare the Python environment and `.env`

```powershell
py -m venv .venv
if (-not (Test-Path .\.env)) { Copy-Item .\.env.example .\.env }
.\.venv\Scripts\python.exe -c "import secrets; print(secrets.token_urlsafe(48))"
.\.venv\Scripts\python.exe -m pip install -r .\requirements.txt
```

For a fresh checkout, put the generated value in `JWT_SECRET_KEY` and set a strong `BOOTSTRAP_ADMIN_PASSWORD` in `.env` before starting the API. If `.venv` already exists, you can skip creating it and run the pip install command. Do not commit `.env`.

## Configuration

The ignored `.env` file is the configuration source for local emulators and credentials. It is created from [`.env.example`](./.env.example). Important settings:

| Setting | Purpose |
| --- | --- |
| `AZURE_STORAGE_CONNECTION_STRING` | Blob Storage/Azurite connection |
| `AZURE_STORAGE_CONTAINER` | Raw upload container |
| `AZURE_STORAGE_BRONZE_CONTAINER` | Bronze Blob container |
| `AZURE_STORAGE_SILVER_CONTAINER` | Silver Blob container |
| `AZURE_STORAGE_GOLD_CONTAINER` | Gold Blob container |
| `SOURCE_BLOB_NAME` | Default blob processed by CLI stages and API calls |
| `COSMOS_ENDPOINT`, `COSMOS_KEY` | Cosmos DB endpoint and credential |
| `COSMOS_DATABASE` | Cosmos database ID |
| `COSMOS_BRONZE_CONTAINER`, `COSMOS_SILVER_CONTAINER`, `COSMOS_GOLD_CONTAINER` | Cosmos containers for each layer |
| `JWT_SECRET_KEY` | Secret used to sign access tokens; must be at least 32 characters |
| `JWT_ACCESS_TOKEN_MINUTES` | JWT lifetime |
| `BOOTSTRAP_ADMIN_USERNAME`, `BOOTSTRAP_ADMIN_PASSWORD` | Credentials for creating the initial admin if it does not exist |
| `DATABASE_PATH` | SQLite user database location |
| `MAX_UPLOAD_BYTES` | Maximum API upload size; currently 25 MiB |

For Azure, replace the local Blob connection string and the Cosmos endpoint/key with the values for your Azure resources. Keep `.env` private and do not commit credentials. The Cosmos containers use the `/source_blob` partition key.

## Run the API

Start the application from the project directory:

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --reload
```

- Swagger UI: <http://127.0.0.1:8000/docs>
- Health check: <http://127.0.0.1:8000/health>

In Swagger UI, click **Authorize** and sign in with the bootstrap administrator credentials from `.env`. The token endpoint accepts OAuth2 form credentials at `POST /auth/token`. Send the returned access token as a Bearer token for protected endpoints.

## API endpoints

| Method | Path | Access | Description |
| --- | --- | --- | --- |
| `GET` | `/health` | Public | Health check |
| `POST` | `/auth/token` | Public | Exchange username/password for a JWT |
| `GET` | `/auth/me` | Any authenticated user | Return the current user |
| `POST` | `/upload` | `UPLOADER`, `DATA_ENGINEER`, `ADMIN` | Validate and upload a CSV to the raw Blob container |
| `GET` | `/data/bronze` | `DATA_ENGINEER`, `ADMIN` | Read paginated Bronze CSV rows from Blob Storage |
| `GET` | `/data/silver` | `DATA_ANALYST`, `DATA_ENGINEER`, `ADMIN` | Read paginated Silver CSV rows |
| `GET` | `/data/gold` | `DATA_ANALYST`, `DATA_ENGINEER`, `ADMIN` | Read paginated Gold CSV rows |
| `POST` | `/ingestion/trigger` | `DATA_ENGINEER`, `ADMIN` | Copy the selected raw blob to Bronze and load it into Cosmos DB |
| `POST` | `/transform/silver` | `DATA_ENGINEER`, `ADMIN` | Transform Bronze to Silver and load Silver into Cosmos DB |
| `POST` | `/transform/gold` | `DATA_ENGINEER`, `ADMIN` | Aggregate Silver to Gold and load Gold into Cosmos DB |
| `GET` | `/admin/users` | `ADMIN` | List users |
| `POST` | `/admin/users` | `ADMIN` | Create a user and assign a role |
| `PATCH` | `/admin/users/{username}/role` | `ADMIN` | Assign a role |
| `PATCH` | `/admin/users/{username}/status` | `ADMIN` | Activate or deactivate a user |
| `PATCH` | `/admin/users/{username}/password` | `ADMIN` | Reset a user's password |
| `DELETE` | `/admin/users/{username}` | `ADMIN` | Delete a user |

Data endpoints accept `blob_name`, `offset`, and `limit` query parameters. The default blob is `SOURCE_BLOB_NAME`; the default page size is 100 rows and the maximum is 1,000. Processing endpoints accept an optional `blob_name` query parameter.

## Roles

| Role | Permissions |
| --- | --- |
| `UPLOADER` | Upload CSV |
| `DATA_ANALYST` | Read Silver and Gold |
| `DATA_ENGINEER` | All Uploader and Data Analyst permissions; read Bronze; trigger ingestion; transform Silver and Gold |
| `ADMIN` | All Data Engineer permissions; manage users and assign roles |

JWTs use HS256 and expire according to `JWT_ACCESS_TOKEN_MINUTES`. Passwords are hashed with Argon2. The API checks the user's current active status and role in SQLite on each request, so role changes and deactivation take effect immediately. The last active administrator cannot be demoted, deactivated, or deleted.

## Run the pipeline

### Through the API

1. `POST /upload` with a CSV file.
2. `POST /ingestion/trigger` (optionally `?blob_name=your-file.csv`).
3. `POST /transform/silver` with the same blob name.
4. `POST /transform/gold` with the same blob name.

Each processing response reports the Blob output and the number of Cosmos documents loaded. Uploading alone only writes the raw Blob; the engineer must trigger each subsequent stage.

### Through the CLI

Upload the included dataset (or specify another local CSV):

```powershell
.\.venv\Scripts\python.exe .\upload_to_blob.py
.\.venv\Scripts\python.exe .\upload_to_blob.py .\path\to\data.csv --blob-name data.csv
```

Then run the stages in order. The CLI stages use `SOURCE_BLOB_NAME`:

```powershell
.\.venv\Scripts\python.exe .\blob_to_bronze.py
.\.venv\Scripts\python.exe .\bronze_to_silver.py
.\.venv\Scripts\python.exe .\silver_to_gold.py
```

### Transformation details

Silver requires the demand-forecasting columns in the input CSV. It standardizes headers to lowercase snake case, parses dates and numeric/boolean values, imputes missing numeric values with the median, fills missing categories with `unknown`, fills missing holidays with the column mode, drops rows with invalid dates or missing product IDs, and removes exact duplicates.

Gold groups rows by `date` and `product_id`. It sums `base_sales` and `demand`, averages numeric features (including price, effects, discount, competitor price, and stock availability), uses the most frequent campaign and seasonal trend, and marks a group as a holiday if any row is a holiday.

The Blob layers store CSV files. Each Cosmos layer stores one document per row, with the original/standardized row under `data` and `source_blob` and `row_number` metadata. IDs are deterministic for a blob and row number, so rerunning a stage updates existing documents; stale trailing rows are removed if the new version is shorter.

## Troubleshooting

- **API startup fails:** confirm both emulators are running and their ports match `.env`. The API provisions the Cosmos database and containers during startup.
- **401 Unauthorized:** request a new token from `/auth/token`; tokens expire.
- **403 Forbidden:** the authenticated user's role does not have permission for that operation.
- **404 Blob not found:** check the blob name in the raw container or pass the correct `blob_name`.
- **Docker port is already allocated:** an emulator is likely already running; use `docker ps` and reuse it instead of starting another instance.
