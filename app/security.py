from datetime import datetime, timedelta, timezone
from typing import Any

import jwt
from pwdlib import PasswordHash

from app.config import get_jwt_secret, get_token_lifetime_minutes


_password_hash = PasswordHash.recommended()


def hash_password(password: str) -> str:
    return _password_hash.hash(password)


def verify_password(password: str, password_digest: str) -> bool:
    return _password_hash.verify(password, password_digest)


def create_access_token(username: str) -> tuple[str, int]:
    lifetime_minutes = get_token_lifetime_minutes()
    now = datetime.now(timezone.utc)
    expires_at = now + timedelta(minutes=lifetime_minutes)
    token = jwt.encode(
        {"sub": username, "iat": now, "exp": expires_at},
        get_jwt_secret(),
        algorithm="HS256",
    )
    return token, lifetime_minutes * 60


def decode_access_token(token: str) -> dict[str, Any]:
    return jwt.decode(
        token,
        get_jwt_secret(),
        algorithms=["HS256"],
        options={"require": ["exp", "sub"]},
    )
