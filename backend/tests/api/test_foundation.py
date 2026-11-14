"""Smoke tests for the FastAPI project foundation."""

import asyncio
import json
from typing import Any

from app.main import app


async def _request_asgi(path: str) -> tuple[int, bytes]:
    """Send a minimal GET request through the ASGI application."""
    messages: list[dict[str, Any]] = []
    request_sent = False

    async def receive() -> dict[str, Any]:
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"testserver"), (b"accept", b"*/*")],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    await app(scope, receive, send)
    status = next(message["status"] for message in messages if message["type"] == "http.response.start")
    body = b"".join(
        message.get("body", b"")
        for message in messages
        if message["type"] == "http.response.body"
    )
    return status, body


def _request(path: str) -> tuple[int, bytes]:
    return asyncio.run(_request_asgi(path))


def test_health_endpoint_returns_expected_response() -> None:
    status, body = _request("/health")

    assert status == 200
    assert json.loads(body) == {
        "status": "ok",
        "service": "configurable-data-quality-management-system",
    }


def test_root_serves_frontend_html() -> None:
    status, body = _request("/")

    assert status == 200
    assert b"<!doctype html>" in body.lower()
    assert b"YottaFlex Data Quality" in body


def test_javascript_asset_is_served() -> None:
    status, body = _request("/js/app.js")

    assert status == 200
    assert b"loadHealth" in body
