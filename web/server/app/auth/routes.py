from typing import Any

from fastapi import APIRouter, Request, Response

from . import attempts, passwords
from .. import db
from .. import tickets
from ..jsonlog import log
from ..problems import Problem
from . import sessions
from .dependencies import BearerToken, User, unauthorized
from .schemas import Credentials, Registration

router = APIRouter(prefix="/v1")


def _session_reply(response: Response, session: dict[str, Any], user: dict[str, Any]) -> dict[str, Any]:
    response.headers["Cache-Control"] = "no-store"  # у тілі токен
    return {**session, "user": user}


@router.post("/auth/register", status_code=201)
async def register(body: Registration, response: Response) -> dict[str, Any]:
    """Новий обліковий запис ролі patient і одразу вхід."""
    login = body.login.lower()
    try:
        async with db.connection() as conn, conn.transaction():
            user = await passwords.create_patient(conn, login, body.name, body.password)
            session = await sessions.open_session(conn, user["id"])
    except passwords.LoginTaken:
        raise Problem(409, "login-taken", "Login is already taken", f"login={login}") from None
    log("auth.registered", user_id=user["id"])
    response.headers["Location"] = "/v1/me"
    return _session_reply(response, session, user)


@router.post("/auth/login")
async def login(body: Credentials, request: Request, response: Response) -> dict[str, Any]:
    name = body.login.lower()
    address = attempts.client_address(request)
    await attempts.count(name, address)
    async with db.connection() as conn, conn.transaction():
        user = await passwords.verify(conn, name, body.password)
        if user is None:
            # одна відповідь і для невідомого логіна, і для хибного пароля
            raise unauthorized("Wrong login or password", slug="invalid-credentials")
        session = await sessions.open_session(conn, user["id"])
    await attempts.reset(name, address)
    log("auth.login", user_id=user["id"])
    return _session_reply(response, session, user)


@router.post("/auth/logout", status_code=204, response_class=Response)  # без тіла й без Content-Type
async def logout(user: User, token: BearerToken) -> None:
    # О5.1: сигнал шлюзам — у тій самій транзакції; з'єднання цієї сесії закриються кодом 1008
    async with db.connection() as conn, conn.transaction():
        await sessions.destroy(conn, token)
        await tickets.revoke(conn, user["id"], token)
    log("auth.logout", user_id=user["id"])


@router.get("/me")
async def me(user: User) -> dict[str, Any]:
    return user
