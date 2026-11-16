from __future__ import annotations

import hashlib
import hmac
import json
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest
from pydantic import ValidationError

from app.callbacks import dispatcher as dispatcher_module
from app.callbacks.dispatcher import CallbackDispatcher
from app.callbacks.safety import (
    UnsafeCallbackURL,
    check_callback_host,
    ensure_public_destination,
    sign_callback,
)
from app.schemas.jobs import JobCreate

PUBLIC_URL = "http://93.184.215.14/hooks/queueforge"


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/hook",
        "http://localhost:8000/hook",
        "http://api.localhost/hook",
        "http://10.0.0.5/hook",
        "http://192.168.1.10/hook",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::1]/hook",
        "http://[::ffff:127.0.0.1]/hook",
        "http://0.0.0.0/hook",
    ],
)
def test_internal_callback_hosts_are_refused(url: str) -> None:
    with pytest.raises(UnsafeCallbackURL):
        check_callback_host(url)


@pytest.mark.parametrize("url", ["https://hooks.example.com/x", PUBLIC_URL])
def test_public_callback_hosts_pass(url: str) -> None:
    check_callback_host(url)


def test_job_submission_rejects_internal_callback() -> None:
    with pytest.raises(ValidationError):
        JobCreate(type="demo.echo", callback_url="http://169.254.169.254/latest/")
    job = JobCreate(type="demo.echo", callback_url="https://hooks.example.com/done")
    assert str(job.callback_url) == "https://hooks.example.com/done"


@pytest.mark.asyncio
async def test_name_that_resolves_inside_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_getaddrinfo(host, port, **kwargs):
        return [(2, 1, 6, "", ("10.1.2.3", port))]

    import asyncio

    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "getaddrinfo", fake_getaddrinfo)
    with pytest.raises(UnsafeCallbackURL):
        await ensure_public_destination("https://rebind.example.com/hook")


def _job(url: str) -> SimpleNamespace:
    return SimpleNamespace(
        id=uuid.uuid4(),
        type="demo.echo",
        status=SimpleNamespace(value="completed"),
        result={"ok": True},
        error=None,
        retry_count=0,
        completed_at=datetime(2026, 11, 16, tzinfo=UTC),
        callback_url=url,
    )


def _settings(**overrides) -> SimpleNamespace:
    values = {
        "callback_connect_timeout_seconds": 1.0,
        "callback_read_timeout_seconds": 1.0,
        "callback_max_attempts": 1,
        "callback_base_delay_seconds": 0.0,
        "callback_secret": None,
        "callback_allow_private_networks": False,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _capture(monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(204)

    real_client = httpx.AsyncClient

    def client_factory(**kwargs):
        return real_client(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(dispatcher_module.httpx, "AsyncClient", client_factory)
    return seen


@pytest.mark.asyncio
async def test_callback_is_signed_when_secret_is_set(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture(monkeypatch)
    dispatcher = CallbackDispatcher()
    dispatcher.settings = _settings(callback_secret="shared-secret")

    assert await dispatcher.dispatch(_job(PUBLIC_URL)) is True

    request = seen[0]
    header = request.headers["X-QueueForge-Signature"]
    timestamp = int(header.split(",")[0].removeprefix("t="))
    expected = hmac.new(
        b"shared-secret", str(timestamp).encode() + b"." + request.content, hashlib.sha256
    ).hexdigest()
    assert header == f"t={timestamp},v1={expected}"
    assert header == sign_callback(request.content, "shared-secret", timestamp)
    assert json.loads(request.content)["job"]["status"] == "completed"


@pytest.mark.asyncio
async def test_callback_to_internal_address_is_not_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture(monkeypatch)
    dispatcher = CallbackDispatcher()
    dispatcher.settings = _settings()

    assert await dispatcher.dispatch(_job("http://127.0.0.1:9000/hook")) is False
    assert seen == []


@pytest.mark.asyncio
async def test_private_networks_can_be_allowed(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture(monkeypatch)
    dispatcher = CallbackDispatcher()
    dispatcher.settings = _settings(callback_allow_private_networks=True)

    assert await dispatcher.dispatch(_job("http://127.0.0.1:9000/hook")) is True
    assert "X-QueueForge-Signature" not in seen[0].headers
