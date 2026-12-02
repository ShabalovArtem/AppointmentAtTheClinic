from typing import Annotated, Any

from fastapi import Depends, Request

from .. import db
from ..problems import Problem
from . import sessions


def unauthorized(title: str, slug: str = "unauthorized") -> Problem:
    return Problem(401, slug, title, headers={"WWW-Authenticate": "Bearer"})


def bearer_token(request: Request) -> str:
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise unauthorized("Login required")
    return token.strip()


BearerToken = Annotated[str, Depends(bearer_token)]


async def current_user(token: BearerToken) -> dict[str, Any]:
    async with db.connection() as conn:
        user = await sessions.find_user(conn, token)
    if user is None:
        raise unauthorized("Invalid or expired token")
    return user


User = Annotated[dict[str, Any], Depends(current_user)]


async def require_staff(user: User) -> dict[str, Any]:
    if user["role"] != "staff":
        raise Problem(403, "forbidden", "Only registry staff may do this")
    return user


Staff = Annotated[dict[str, Any], Depends(require_staff)]
