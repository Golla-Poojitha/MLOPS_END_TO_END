import re
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.rbac import Role


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int


class UserCreate(StrictModel):
    username: str = Field(min_length=3, max_length=64)
    password: str = Field(min_length=12, max_length=128)
    role: Role

    @field_validator("username")
    @classmethod
    def validate_username(cls, value: str) -> str:
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{2,63}", value) is None:
            raise ValueError(
                "Username must use 3-64 letters, numbers, dots, underscores, or hyphens."
            )
        return value


class UserRoleUpdate(StrictModel):
    role: Role


class UserStatusUpdate(StrictModel):
    is_active: bool


class UserPasswordUpdate(StrictModel):
    password: str = Field(min_length=12, max_length=128)


class UserResponse(BaseModel):
    username: str
    role: Role
    is_active: bool
    created_at: datetime


class UploadResponse(BaseModel):
    container: str
    blob_name: str
    size_bytes: int
