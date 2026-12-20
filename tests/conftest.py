from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from clients import make_client
from fake_api import FakeAPI

TEST_KEY = "mf_live_TESTKEY0123456789abcdef"


class FakeClock:
    """Replaces time.monotonic and time.sleep of a client: sleeping only moves the clock."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """No key, proxy or netrc of the machine running the tests."""
    for name in ("MAILFETCH_KEY", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    monkeypatch.setenv("NETRC", "/nonexistent-netrc")


@pytest.fixture
def server() -> Iterator[FakeAPI]:
    api = FakeAPI().start()
    yield api
    api.stop()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def proxy() -> Iterator[FakeAPI]:
    """A second fake server, playing an HTTP proxy."""
    api = FakeAPI().start()
    yield api
    api.stop()


@pytest.fixture(params=["sync", "async"])
def make(request: pytest.FixtureRequest, clock: FakeClock) -> Iterator[Callable[..., Any]]:
    """Factory of clients of one kind (each test runs once per kind), with the fake clock."""
    runner = asyncio.Runner() if request.param == "async" else None
    created: list[Any] = []

    def make(base_url: str, api_key: str | None = TEST_KEY) -> Any:
        client = make_client(request.param, runner, api_key, base_url, clock)
        created.append(client)
        return client

    yield make
    for client in created:
        client.close()
    if runner is not None:
        runner.close()


@pytest.fixture
def mf(make: Callable[..., Any], server: FakeAPI) -> Any:
    return make(server.url)


def message_json(**changes: Any) -> dict[str, Any]:
    """A full message as the API returns it."""
    data: dict[str, Any] = {
        "id": "msg_01JDX4K7Q2M8V3N5P9R1T6W0YZ",
        "to": "signup-x7k2m9qa.kd34@pluh.app",
        "routing": "tag",
        "tag": "signup-x7k2m9qa",
        "domain": "pluh.app",
        "from": {"address": "no-reply@pluh.app", "name": "Example App"},
        "envelope_from": "bounce@pluh.app",
        "subject": "Your verification code",
        "received_at": "2026-11-28T14:03:11.123Z",
        "expires_at": "2026-12-01T14:03:11.123Z",
        "codes": [{"value": "482913", "source": "text", "confidence": "high"}],
        "links": [
            {"url": "https://pluh.app/verify?token=abc123", "text": "Verify email", "kind": "verify", "source": "html"}
        ],
        "attachments": [
            {
                "id": "att_01JDX4K7R4T6V8W0X2Y4Z6A8B0",
                "filename": "invoice.pdf",
                "content_type": "application/pdf",
                "size": 48211,
            }
        ],
        "size": 18234,
        "parse_failed": False,
        "text": "Your code is 482913.",
        "html": "<p>Your code is <b>482913</b></p>",
    }
    data.update(changes)
    return data


def item_json(**changes: Any) -> dict[str, Any]:
    """A message as listed: without text and html."""
    data = message_json(**changes)
    del data["text"], data["html"]
    return data


def me_json(**changes: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "plan": "free",
        "account_code": "kd34",
        "domains": ["pluh.app"],
        "limits": {"emails_per_day": 100, "rate_limit_per_second": 5},
        "usage": {"emails_this_month": 112, "emails_today": 9, "month_resets_at": "2026-12-01T00:00:00Z"},
    }
    data.update(changes)
    return data


def error_json(code: str, retryable: bool = False, retry_after: int | None = None) -> dict[str, Any]:
    return {
        "error": {"code": code, "message": f"{code} happened", "retryable": retryable, "retry_after": retry_after},
        "request_id": "req_TEST",
    }
