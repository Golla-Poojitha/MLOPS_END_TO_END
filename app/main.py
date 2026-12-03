import csv
import io
import sqlite3
from contextlib import asynccontextmanager
from enum import Enum
from pathlib import PurePath
from typing import Annotated, Any

import jwt
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.blob import BlobServiceClient
from fastapi import Depends, FastAPI, File, HTTPException, Query, UploadFile, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm

from app.config import (
    get_jwt_secret,
    get_max_upload_bytes,
    get_token_lifetime_minutes,
)
from app.database import (
    LastActiveAdminError,
    UserNotFoundError,
    create_user,
    delete_user,
    get_user,
    initialize_database,
    list_users,
    set_user_active,
    set_user_password,
    set_user_role,
)
from app.rbac import Permission, Role, has_permission
from app.schemas import (
    TokenResponse,
    UploadResponse,
    UserCreate,
    UserPasswordUpdate,
    UserResponse,
    UserRoleUpdate,
    UserStatusUpdate,
)
from app.security import create_access_token, verify_password
from bronze_to_silver import clean_csv
from cosmos_store import ensure_cosmos_resources, load_csv_layer
from pipeline_common import (
    download_blob,
    get_blob_service_client,
    get_setting,
    get_source_blob_name,
    upload_blob,
)
from silver_to_gold import aggregate_csv


class DataLayer(str, Enum):
    bronze = "bronze"
    silver = "silver"
    gold = "gold"


@asynccontextmanager
async def lifespan(_: FastAPI):
    get_jwt_secret()
    get_token_lifetime_minutes()
    get_max_upload_bytes()
    initialize_database()
    ensure_cosmos_resources()
    yield


app = FastAPI(title="MLOps Data Pipeline API", version="1.0.0", lifespan=lifespan)
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired access token.",
        headers={"WWW-Authenticate": "Bearer"},
    )


def get_current_user(token: Annotated[str, Depends(oauth2_scheme)]) -> dict[str, Any]:
    try:
        payload = jwt.decode(
            token,
            get_jwt_secret(),
            algorithms=["HS256"],
            options={"require": ["exp", "sub"]},
        )
    except jwt.InvalidTokenError as error:
        raise _unauthorized() from error

    username = payload.get("sub")
    if not isinstance(username, str):
        raise _unauthorized()
    user = get_user(username)
    if user is None or not user["is_active"]:
        raise _unauthorized()
    return user


def require_permission(permission: Permission):
    def dependency(
        user: Annotated[dict[str, Any], Depends(get_current_user)],
    ) -> dict[str, Any]:
        try:
            role = Role(user["role"])
        except ValueError as error:
            raise HTTPException(status_code=403, detail="User role is invalid.") from error
        if not has_permission(role, permission):
            raise HTTPException(status_code=403, detail="Insufficient permissions.")
        return user

    return dependency


def _public_user(user: dict[str, Any]) -> UserResponse:
    return UserResponse(
        username=user["username"],
        role=user["role"],
        is_active=bool(user["is_active"]),
        created_at=user["created_at"],
    )


def _service() -> BlobServiceClient:
    return get_blob_service_client()


def _blob_or_404(service: BlobServiceClient, container_name: str, blob_name: str) -> bytes:
    try:
        return download_blob(service, container_name, blob_name)
    except ResourceNotFoundError as error:
        raise HTTPException(status_code=404, detail="Blob was not found.") from error


def _layer_container(layer: DataLayer) -> str:
    return get_setting(f"AZURE_STORAGE_{layer.value.upper()}_CONTAINER")


def _selected_blob_name(blob_name: str | None) -> str:
    name = blob_name or get_source_blob_name()
    if not name.strip():
        raise HTTPException(status_code=400, detail="blob_name cannot be empty.")
    return name


def _parse_csv(data: bytes) -> tuple[list[str], list[dict[str, str]]]:
    try:
        text = data.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text, newline=""))
        if not reader.fieldnames or any(not name for name in reader.fieldnames):
            raise ValueError("CSV must have a non-empty header row.")
        return reader.fieldnames, list(reader)
    except (UnicodeDecodeError, csv.Error, ValueError) as error:
        raise HTTPException(status_code=500, detail="Stored blob is not a valid UTF-8 CSV.") from error


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/auth/token", response_model=TokenResponse)
def issue_token(
    form: Annotated[OAuth2PasswordRequestForm, Depends()],
) -> TokenResponse:
    user = get_user(form.username)
    if (
        user is None
        or not user["is_active"]
        or not verify_password(form.password, user["password_hash"])
    ):
        raise _unauthorized()

    token, expires_in = create_access_token(user["username"])
    return TokenResponse(access_token=token, expires_in=expires_in)


@app.get("/auth/me", response_model=UserResponse)
def who_am_i(
    user: Annotated[dict[str, Any], Depends(get_current_user)],
) -> UserResponse:
    return _public_user(user)


@app.post("/upload", response_model=UploadResponse, status_code=status.HTTP_201_CREATED)
def upload_csv(
    file: Annotated[UploadFile, File()],
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.UPLOAD_CSV))],
) -> UploadResponse:
    filename = (file.filename or "").replace("\\", "/").rsplit("/", 1)[-1]
    if not filename or PurePath(filename).suffix.lower() != ".csv":
        raise HTTPException(status_code=400, detail="A .csv file is required.")

    content = file.file.read(get_max_upload_bytes() + 1)
    if len(content) > get_max_upload_bytes():
        raise HTTPException(status_code=413, detail="CSV exceeds the configured upload limit.")
    if not content:
        raise HTTPException(status_code=400, detail="CSV file is empty.")
    try:
        header = next(csv.reader(io.StringIO(content.decode("utf-8-sig"), newline="")), None)
    except (UnicodeDecodeError, csv.Error) as error:
        raise HTTPException(status_code=400, detail="File is not a valid UTF-8 CSV.") from error
    if not header or not any(column.strip() for column in header):
        raise HTTPException(status_code=400, detail="CSV must contain a header row.")

    container_name = get_setting("AZURE_STORAGE_CONTAINER")
    size = upload_blob(_service(), container_name, filename, content)
    return UploadResponse(container=container_name, blob_name=filename, size_bytes=size)


@app.get("/data/{layer}")
def read_layer(
    layer: DataLayer,
    user: Annotated[dict[str, Any], Depends(get_current_user)],
    blob_name: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> dict[str, object]:
    permission_by_layer = {
        DataLayer.bronze: Permission.READ_BRONZE,
        DataLayer.silver: Permission.READ_SILVER,
        DataLayer.gold: Permission.READ_GOLD,
    }
    if not has_permission(Role(user["role"]), permission_by_layer[layer]):
        raise HTTPException(status_code=403, detail="Insufficient permissions.")

    name = _selected_blob_name(blob_name)
    payload = _blob_or_404(_service(), _layer_container(layer), name)
    _, rows = _parse_csv(payload)
    return {
        "layer": layer.value,
        "blob_name": name,
        "total": len(rows),
        "offset": offset,
        "limit": limit,
        "items": rows[offset : offset + limit],
    }


@app.post("/ingestion/trigger")
def trigger_ingestion(
    _: Annotated[
        dict[str, Any], Depends(require_permission(Permission.TRIGGER_INGESTION))
    ],
    blob_name: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
) -> dict[str, object]:
    name = _selected_blob_name(blob_name)
    service = _service()
    raw_container = get_setting("AZURE_STORAGE_CONTAINER")
    bronze_container = _layer_container(DataLayer.bronze)
    raw_data = _blob_or_404(service, raw_container, name)
    size = upload_blob(service, bronze_container, name, raw_data)
    cosmos_documents = load_csv_layer("bronze", raw_data, name)
    return {
        "stage": "bronze",
        "source_container": raw_container,
        "container": bronze_container,
        "blob_name": name,
        "size_bytes": size,
        "cosmos_documents": cosmos_documents,
    }


@app.post("/transform/silver")
def transform_silver(
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.TRANSFORM_SILVER))],
    blob_name: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
) -> dict[str, object]:
    name = _selected_blob_name(blob_name)
    service = _service()
    bronze_data = _blob_or_404(service, _layer_container(DataLayer.bronze), name)
    try:
        silver_data, row_count, dropped_rows, duplicates_removed = clean_csv(bronze_data)
    except (UnicodeDecodeError, csv.Error, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    container_name = _layer_container(DataLayer.silver)
    size = upload_blob(service, container_name, name, silver_data)
    cosmos_documents = load_csv_layer("silver", silver_data, name)
    return {
        "stage": "silver",
        "container": container_name,
        "blob_name": name,
        "rows": row_count,
        "dropped_rows": dropped_rows,
        "duplicates_removed": duplicates_removed,
        "size_bytes": size,
        "cosmos_documents": cosmos_documents,
    }


@app.post("/transform/gold")
def transform_gold(
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.TRANSFORM_GOLD))],
    blob_name: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
) -> dict[str, object]:
    name = _selected_blob_name(blob_name)
    service = _service()
    silver_data = _blob_or_404(service, _layer_container(DataLayer.silver), name)
    try:
        gold_data, group_count, source_rows = aggregate_csv(silver_data)
    except (UnicodeDecodeError, csv.Error, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    container_name = _layer_container(DataLayer.gold)
    size = upload_blob(service, container_name, name, gold_data)
    cosmos_documents = load_csv_layer("gold", gold_data, name)
    return {
        "stage": "gold",
        "container": container_name,
        "blob_name": name,
        "source_rows": source_rows,
        "aggregated_rows": group_count,
        "size_bytes": size,
        "cosmos_documents": cosmos_documents,
    }


@app.get("/admin/users", response_model=list[UserResponse])
def get_users(
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.MANAGE_USERS))],
) -> list[UserResponse]:
    return [_public_user(user) for user in list_users()]


@app.post(
    "/admin/users",
    response_model=UserResponse,
    status_code=status.HTTP_201_CREATED,
)
def add_user(
    request: UserCreate,
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.ASSIGN_ROLES))],
) -> UserResponse:
    try:
        return _public_user(create_user(request.username, request.password, request.role))
    except sqlite3.IntegrityError as error:
        if "UNIQUE constraint failed" in str(error):
            raise HTTPException(status_code=409, detail="Username already exists.") from error
        raise


@app.patch("/admin/users/{username}/role", response_model=UserResponse)
def update_user_role(
    username: str,
    request: UserRoleUpdate,
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.ASSIGN_ROLES))],
) -> UserResponse:
    try:
        return _public_user(set_user_role(username, request.role))
    except UserNotFoundError as error:
        raise HTTPException(status_code=404, detail="User not found.") from error
    except LastActiveAdminError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.patch("/admin/users/{username}/status", response_model=UserResponse)
def update_user_status(
    username: str,
    request: UserStatusUpdate,
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.MANAGE_USERS))],
) -> UserResponse:
    try:
        return _public_user(set_user_active(username, request.is_active))
    except UserNotFoundError as error:
        raise HTTPException(status_code=404, detail="User not found.") from error
    except LastActiveAdminError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error


@app.patch("/admin/users/{username}/password", status_code=status.HTTP_204_NO_CONTENT)
def update_user_password(
    username: str,
    request: UserPasswordUpdate,
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.MANAGE_USERS))],
) -> None:
    try:
        set_user_password(username, request.password)
    except UserNotFoundError as error:
        raise HTTPException(status_code=404, detail="User not found.") from error


@app.delete("/admin/users/{username}", status_code=status.HTTP_204_NO_CONTENT)
def remove_user(
    username: str,
    _: Annotated[dict[str, Any], Depends(require_permission(Permission.MANAGE_USERS))],
) -> None:
    try:
        delete_user(username)
    except UserNotFoundError as error:
        raise HTTPException(status_code=404, detail="User not found.") from error
    except LastActiveAdminError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
