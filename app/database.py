import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator

from app.config import get_database_path
from app.rbac import Role
from app.security import hash_password


class UserNotFoundError(Exception):
    pass


class LastActiveAdminError(Exception):
    pass


@contextmanager
def _connection() -> Iterator[sqlite3.Connection]:
    path = get_database_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=10)
    connection.row_factory = sqlite3.Row
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _public_user(row: sqlite3.Row) -> dict[str, object]:
    return {
        "username": row["username"],
        "role": row["role"],
        "is_active": bool(row["is_active"]),
        "created_at": row["created_at"],
    }


def initialize_database() -> None:
    with _connection() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                username TEXT PRIMARY KEY COLLATE NOCASE,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL CHECK (
                    role IN ('UPLOADER', 'DATA_ANALYST', 'DATA_ENGINEER', 'ADMIN')
                ),
                is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
                created_at TEXT NOT NULL
            )
            """
        )

        username = os.getenv("BOOTSTRAP_ADMIN_USERNAME", "").strip()
        password = os.getenv("BOOTSTRAP_ADMIN_PASSWORD", "")
        if bool(username) != bool(password):
            raise RuntimeError(
                "Set both BOOTSTRAP_ADMIN_USERNAME and BOOTSTRAP_ADMIN_PASSWORD."
            )
        if username:
            existing = connection.execute(
                "SELECT 1 FROM users WHERE username = ?", (username,)
            ).fetchone()
            if existing is None:
                _insert_user(connection, username, password, Role.ADMIN)

        active_admin = connection.execute(
            "SELECT 1 FROM users WHERE role = 'ADMIN' AND is_active = 1 LIMIT 1"
        ).fetchone()
        if active_admin is None:
            raise RuntimeError(
                "No active administrator exists; configure bootstrap admin credentials."
            )


def _insert_user(
    connection: sqlite3.Connection, username: str, password: str, role: Role
) -> None:
    connection.execute(
        """
        INSERT INTO users (username, password_hash, role, is_active, created_at)
        VALUES (?, ?, ?, 1, ?)
        """,
        (
            username,
            hash_password(password),
            role.value,
            datetime.now(timezone.utc).isoformat(),
        ),
    )


def get_user(username: str) -> dict[str, object] | None:
    with _connection() as connection:
        row = connection.execute(
            "SELECT * FROM users WHERE username = ?", (username,)
        ).fetchone()
        return dict(row) if row is not None else None


def list_users() -> list[dict[str, object]]:
    with _connection() as connection:
        rows = connection.execute(
            "SELECT username, role, is_active, created_at FROM users ORDER BY username"
        ).fetchall()
        return [_public_user(row) for row in rows]


def create_user(username: str, password: str, role: Role) -> dict[str, object]:
    with _connection() as connection:
        _insert_user(connection, username, password, role)
        row = connection.execute(
            "SELECT username, role, is_active, created_at FROM users WHERE username = ?",
            (username,),
        ).fetchone()
        return _public_user(row)


def _require_another_active_admin(
    connection: sqlite3.Connection, username: str
) -> None:
    remaining = connection.execute(
        """
        SELECT COUNT(*) FROM users
        WHERE role = 'ADMIN' AND is_active = 1 AND username != ?
        """,
        (username,),
    ).fetchone()[0]
    if remaining == 0:
        raise LastActiveAdminError("The last active administrator cannot be removed.")


def set_user_role(username: str, role: Role) -> dict[str, object]:
    with _connection() as connection:
        current = connection.execute(
            "SELECT role, is_active FROM users WHERE username = ?", (username,)
        ).fetchone()
        if current is None:
            raise UserNotFoundError(username)
        if (
            current["role"] == Role.ADMIN.value
            and current["is_active"]
            and role is not Role.ADMIN
        ):
            _require_another_active_admin(connection, username)
        connection.execute(
            "UPDATE users SET role = ? WHERE username = ?", (role.value, username)
        )
        row = connection.execute(
            "SELECT username, role, is_active, created_at FROM users WHERE username = ?",
            (username,),
        ).fetchone()
        return _public_user(row)


def set_user_active(username: str, is_active: bool) -> dict[str, object]:
    with _connection() as connection:
        current = connection.execute(
            "SELECT role, is_active FROM users WHERE username = ?", (username,)
        ).fetchone()
        if current is None:
            raise UserNotFoundError(username)
        if current["role"] == Role.ADMIN.value and current["is_active"] and not is_active:
            _require_another_active_admin(connection, username)
        connection.execute(
            "UPDATE users SET is_active = ? WHERE username = ?",
            (int(is_active), username),
        )
        row = connection.execute(
            "SELECT username, role, is_active, created_at FROM users WHERE username = ?",
            (username,),
        ).fetchone()
        return _public_user(row)


def set_user_password(username: str, password: str) -> None:
    with _connection() as connection:
        result = connection.execute(
            "UPDATE users SET password_hash = ? WHERE username = ?",
            (hash_password(password), username),
        )
        if result.rowcount == 0:
            raise UserNotFoundError(username)


def delete_user(username: str) -> None:
    with _connection() as connection:
        current = connection.execute(
            "SELECT role, is_active FROM users WHERE username = ?", (username,)
        ).fetchone()
        if current is None:
            raise UserNotFoundError(username)
        if current["role"] == Role.ADMIN.value and current["is_active"]:
            _require_another_active_admin(connection, username)
        connection.execute("DELETE FROM users WHERE username = ?", (username,))
