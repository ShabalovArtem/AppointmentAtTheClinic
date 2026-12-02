from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StringConstraints

from ..validation import Text

BCRYPT_MAX_BYTES = 72


def _fits_bcrypt(value: str) -> str:
    if len(value.encode()) > BCRYPT_MAX_BYTES:  # bcrypt мовчки відкидає решту байтів
        raise ValueError(f"must be at most {BCRYPT_MAX_BYTES} bytes in UTF-8")
    return value


class Credentials(BaseModel):
    model_config = ConfigDict(extra="forbid")
    login: Annotated[Text, Field(min_length=1, max_length=40)]
    password: Annotated[Text, Field(min_length=1, max_length=200)]


class Registration(BaseModel):
    model_config = ConfigDict(extra="forbid")  # role, id — 422: ролі staff через реєстрацію не отримати
    login: str = Field(pattern=r"^[A-Za-z0-9._-]{3,40}$")
    password: Annotated[Text, Field(min_length=8), AfterValidator(_fits_bcrypt)]
    name: Annotated[Text, StringConstraints(strip_whitespace=True, min_length=2, max_length=100)]
