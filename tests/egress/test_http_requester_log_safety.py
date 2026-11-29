"""Partner errors are logged usefully (status, error code, endpoint) without
the token or phone number we sent, even when the partner echoes them back."""

from __future__ import annotations

import json
from typing import List

import pytest
from loguru import logger

import app.core.security.ssrf as ssrf

# isort: off
# template.types must load before the transport modules (see
# test_http_requester_read.py).
from app.ai.voice.agents.breeze_buddy.template.types import HttpRequestConfig

import app.ai.voice.agents.breeze_buddy.handlers.transport.http_requester as hr

# isort: on

TOKEN = "77b514bb-692e-41b7-be69-000000000000"
BEARER = "bearer-secret-123456"
PHONE = "+919876543210"
BODY = json.dumps(
    {
        "errorCode": "INVALID_TOKEN",
        "errorMessage": f"Invalid token: {TOKEN} / {BEARER} for {PHONE}",
    }
).encode()


class _Content:
    def __init__(self, body: bytes) -> None:
        self._chunks = [body]

    async def read(self, n: int) -> bytes:
        return self._chunks.pop(0) if self._chunks else b""


class _Response:
    status = 401
    headers = {"Content-Type": "application/json"}

    def __init__(self) -> None:
        self.content = _Content(BODY)

    async def __aenter__(self) -> "_Response":
        return self

    async def __aexit__(self, *exc) -> bool:
        return False

    def release(self) -> None:
        pass


class _Session:
    async def request(self, method, url, **kwargs) -> _Response:
        return _Response()


@pytest.fixture(autouse=True)
def _public_dns(monkeypatch):
    async def resolve(hostname, port):
        return ["93.184.216.34"]

    monkeypatch.setattr(ssrf, "_resolve_host", resolve)


@pytest.fixture()
def logs():
    lines: List[str] = []
    sink = logger.add(lambda m: lines.append(str(m)), level="DEBUG")
    yield lines
    logger.remove(sink)


async def test_partner_401_is_logged_with_code_and_endpoint_not_secrets(logs):
    cfg = HttpRequestConfig(
        url="https://dashboard.example.com/api/driver/info",
        method="GET",
        headers={"token": TOKEN, "Authorization": f"Bearer {BEARER}"},
        query_params={"mobileNumber": PHONE},
        max_retries=1,
    )
    executor = hr.HttpRequestExecutor(_Session())  # pyrefly: ignore[bad-argument-type]

    result = await executor.execute(cfg, fire_and_forget=False)

    # The caller (the call flow / LLM tool) still gets the partner's full answer.
    assert result == (401, BODY.decode())

    logged = "\n".join(logs)
    assert "INVALID_TOKEN" in logged
    assert "https://dashboard.example.com/api/driver/info?REDACTED" in logged
    assert (
        "client error 401 from https://dashboard.example.com/api/driver/info" in logged
    )
    for secret in (TOKEN, BEARER, PHONE, "mobileNumber="):
        assert secret not in logged, secret
