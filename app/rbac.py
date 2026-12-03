from enum import Enum


class Role(str, Enum):
    UPLOADER = "UPLOADER"
    DATA_ANALYST = "DATA_ANALYST"
    DATA_ENGINEER = "DATA_ENGINEER"
    ADMIN = "ADMIN"


class Permission(str, Enum):
    UPLOAD_CSV = "upload_csv"
    READ_BRONZE = "read_bronze"
    READ_SILVER = "read_silver"
    READ_GOLD = "read_gold"
    TRIGGER_INGESTION = "trigger_ingestion"
    TRANSFORM_SILVER = "transform_silver"
    TRANSFORM_GOLD = "transform_gold"
    MANAGE_USERS = "manage_users"
    ASSIGN_ROLES = "assign_roles"


UPLOADER_PERMISSIONS = frozenset({Permission.UPLOAD_CSV})
ANALYST_PERMISSIONS = frozenset({Permission.READ_SILVER, Permission.READ_GOLD})
ENGINEER_PERMISSIONS = frozenset(
    {
        Permission.READ_BRONZE,
        Permission.TRIGGER_INGESTION,
        Permission.TRANSFORM_SILVER,
        Permission.TRANSFORM_GOLD,
    }
)

ROLE_PERMISSIONS = {
    Role.UPLOADER: UPLOADER_PERMISSIONS,
    Role.DATA_ANALYST: ANALYST_PERMISSIONS,
    Role.DATA_ENGINEER: (
        UPLOADER_PERMISSIONS | ANALYST_PERMISSIONS | ENGINEER_PERMISSIONS
    ),
    Role.ADMIN: (
        UPLOADER_PERMISSIONS
        | ANALYST_PERMISSIONS
        | ENGINEER_PERMISSIONS
        | frozenset({Permission.MANAGE_USERS, Permission.ASSIGN_ROLES})
    ),
}


def has_permission(role: Role, permission: Permission) -> bool:
    return permission in ROLE_PERMISSIONS[role]
