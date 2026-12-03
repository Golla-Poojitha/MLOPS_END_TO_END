import os
from pathlib import Path

from dotenv import load_dotenv


PROJECT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_DIR / ".env")


def get_jwt_secret() -> str:
    secret = os.getenv("JWT_SECRET_KEY", "")
    if len(secret) < 32:
        raise RuntimeError("JWT_SECRET_KEY must contain at least 32 characters.")
    return secret


def get_token_lifetime_minutes() -> int:
    try:
        minutes = int(os.getenv("JWT_ACCESS_TOKEN_MINUTES", "30"))
    except ValueError as error:
        raise RuntimeError("JWT_ACCESS_TOKEN_MINUTES must be a positive integer.") from error
    if minutes <= 0:
        raise RuntimeError("JWT_ACCESS_TOKEN_MINUTES must be a positive integer.")
    return minutes


def get_database_path() -> Path:
    configured_path = Path(os.getenv("DATABASE_PATH", "data/users.sqlite3"))
    return configured_path if configured_path.is_absolute() else PROJECT_DIR / configured_path


def get_max_upload_bytes() -> int:
    try:
        size = int(os.getenv("MAX_UPLOAD_BYTES", str(25 * 1024 * 1024)))
    except ValueError as error:
        raise RuntimeError("MAX_UPLOAD_BYTES must be a positive integer.") from error
    if size <= 0:
        raise RuntimeError("MAX_UPLOAD_BYTES must be a positive integer.")
    return size
