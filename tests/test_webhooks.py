"""Webhooks: the resource of both clients (through the adapter), and verify_webhook / parse_webhook."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from conftest import FakeClock, error_json
from fake_api import FakeAPI

from mailfetch import (
    Delivery,
    MailFetchConnectionError,
    MailFetchError,
    NotFoundError,
    Webhook,
    WebhookCreated,
    WebhookSignatureError,
    _core,
    parse_webhook,
    verify_webhook,
)

SECRET_IN_TEST = "whsec_" + "A" * 43
URL = "https://example.com/mailfetch-hook"


def webhook_json(**changes: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": "whk_1",
        "url": URL,
        "filter_to": "signup",
        "active": True,
        "consecutive_failures": 0,
        "failing_since": None,
        "created_at": "2026-11-28T10:15:00Z",
    }
    data.update(changes)
    return data


def delivery_json(**changes: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": "dlv_1",
        "webhook_id": "whk_1",
        "event": "message.received",
        "test": True,
        "message_id": None,
        "status": "pending",
        "attempt": 0,
        "status_code": None,
        "error": None,
        "next_attempt_at": "2026-11-28T10:16:00Z",
        "delivered_at": None,
        "created_at": "2026-11-28T10:15:00Z",
    }
    data.update(changes)
    return data


# ---------------------------------------------------------------- the resource, both clients


def test_create(mf: Any, server: FakeAPI) -> None:
    server.answer(status=201, json=webhook_json(secret=SECRET_IN_TEST))
    created = mf.webhooks.create(URL, filter_to="signup")
    assert isinstance(created, WebhookCreated) and isinstance(created, Webhook)
    assert created.secret == SECRET_IN_TEST
    assert SECRET_IN_TEST not in repr(created) and SECRET_IN_TEST not in str(created)
    assert created.created_at == datetime(2026, 11, 28, 10, 15, tzinfo=UTC)
    sent = server.requests[0]
    assert (sent.method, sent.path) == ("POST", "/v1/webhooks")
    assert json.loads(sent.body) == {"url": URL, "filter_to": "signup"}
    assert sent.headers["content-type"] == "application/json"


def test_create_is_never_resent(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(cut=True)
    with pytest.raises(MailFetchConnectionError, match=r"check webhooks\.list\(\)"):
        mf.webhooks.create(URL)
    server.answer(status=503, body=b"deploying")
    with pytest.raises(MailFetchError):
        mf.webhooks.create(URL)
    assert len(server.requests) == 2 and clock.sleeps == []


def test_create_retried_after_429(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(status=429, json=error_json("rate_limited", True, 1))
    server.answer(status=201, json=webhook_json(secret=SECRET_IN_TEST))
    assert mf.webhooks.create(URL).id == "whk_1"
    assert clock.sleeps == [1]


def test_list_delete_enable(mf: Any, server: FakeAPI) -> None:
    server.answer(json={"webhooks": [webhook_json(), webhook_json(id="whk_2", filter_to=None)]})
    server.answer(status=204)
    server.answer(json=webhook_json(active=True, failing_since=None))
    webhooks = mf.webhooks.list()
    assert [w.id for w in webhooks] == ["whk_1", "whk_2"] and webhooks[1].filter_to is None
    assert mf.webhooks.delete("whk_1") is None
    assert mf.webhooks.enable("whk_1").active is True
    assert [(r.method, r.path) for r in server.requests] == [
        ("GET", "/v1/webhooks"),
        ("DELETE", "/v1/webhooks/whk_1"),
        ("POST", "/v1/webhooks/whk_1/enable"),
    ]


@pytest.mark.parametrize("status", [200, 201])  # 200: the test delivery still pending; 201: a new one
def test_test_event(mf: Any, server: FakeAPI, status: int) -> None:
    server.answer(status=status, json=delivery_json())
    delivery = mf.webhooks.test("whk_1")
    assert isinstance(delivery, Delivery) and delivery.test is True and delivery.message_id is None
    assert (server.requests[0].method, server.requests[0].path) == ("POST", "/v1/webhooks/whk_1/test")


def test_deliveries_follow_pages_with_limit(mf: Any, server: FakeAPI) -> None:
    server.answer(json={"deliveries": [delivery_json(id="d1"), delivery_json(id="d2")], "next_cursor": "c1"})
    server.answer(json={"deliveries": [delivery_json(id="d3"), delivery_json(id="d4")], "next_cursor": "c2"})
    deliveries = list(mf.webhooks.deliveries("whk_1", limit=3))
    assert [d.id for d in deliveries] == ["d1", "d2", "d3"]
    assert [r.params for r in server.requests] == [{"limit": "3"}, {"limit": "1", "cursor": "c1"}]
    assert server.requests[0].path == "/v1/webhooks/whk_1/deliveries"


def test_retry_is_not_resent(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(cut=True)
    with pytest.raises(MailFetchConnectionError, match=r"check webhooks\.deliveries\(\)"):
        mf.webhooks.retry("whk_1", "dlv_1")
    server.answer(json=delivery_json(status="pending", attempt=7))
    assert mf.webhooks.retry("whk_1", "dlv_1").attempt == 7
    assert server.requests[1].path == "/v1/webhooks/whk_1/deliveries/dlv_1/retry"
    assert clock.sleeps == []


@pytest.mark.parametrize(
    ("call", "answer"),
    [
        (lambda mf: mf.webhooks.list(), {"webhooks": []}),
        (lambda mf: list(mf.webhooks.deliveries("whk_1")), {"deliveries": [], "next_cursor": None}),
        (lambda mf: mf.webhooks.enable("whk_1"), webhook_json()),
        (lambda mf: mf.webhooks.test("whk_1"), delivery_json()),
    ],
)
def test_resent_after_cut_and_503(mf: Any, server: FakeAPI, clock: FakeClock, call: Any, answer: Any) -> None:
    server.answer(cut=True)
    server.answer(status=503, body=b"deploying")
    server.answer(json=answer)
    call(mf)
    assert len(server.requests) == 3 and clock.sleeps == [0.5, 1.0]


def test_delete_resent_then_404_is_success(mf: Any, server: FakeAPI) -> None:
    server.answer(cut=True)
    server.answer(status=404, json=error_json("not_found"))
    mf.webhooks.delete("whk_1")
    server.answer(status=404, json=error_json("not_found"))
    with pytest.raises(NotFoundError):
        mf.webhooks.delete("whk_1")


# ---------------------------------------------------------------- verify_webhook and parse_webhook

# Made by the MailFetch webhook sender with a dummy secret.
VECTOR = json.loads((Path(__file__).parent / "webhook_vector.json").read_text())
BODY = base64.b64decode(VECTOR["body_base64"])
T = VECTOR["t"]


@pytest.fixture
def at_delivery_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_core, "_now", lambda: T + 10)


def changed_byte(body: bytes) -> bytes:
    data = bytearray(body)
    data[len(data) // 2] ^= 0x01
    return bytes(data)


def test_vector_passes(at_delivery_time: None) -> None:
    assert verify_webhook(BODY, VECTOR["signature"], VECTOR["secret"]) is True
    assert verify_webhook(bytearray(BODY), VECTOR["signature"], VECTOR["secret"]) is True


def test_vector_with_one_changed_byte_fails(at_delivery_time: None) -> None:
    assert verify_webhook(changed_byte(BODY), VECTOR["signature"], VECTOR["secret"]) is False


def test_wrong_secret_fails(at_delivery_time: None) -> None:
    assert verify_webhook(BODY, VECTOR["signature"], VECTOR["secret"][:-1] + "x") is False


@pytest.mark.parametrize("check", [verify_webhook, parse_webhook])
def test_secret_is_configuration(at_delivery_time: None, check: Any) -> None:
    with pytest.raises(ValueError, match="secret is empty"):
        check(BODY, VECTOR["signature"], "")
    with pytest.raises(TypeError, match="secret must be a str"):
        check(BODY, VECTOR["signature"], None)
    with pytest.raises(TypeError, match="secret must be a str"):
        check(BODY, VECTOR["signature"], VECTOR["secret"].encode())


@pytest.mark.parametrize("check", [verify_webhook, parse_webhook])
def test_missing_header_is_not_an_error(at_delivery_time: None, check: Any) -> None:
    if check is verify_webhook:
        assert verify_webhook(BODY, None, VECTOR["secret"]) is False  # type: ignore[arg-type]
        assert verify_webhook(BODY, "", VECTOR["secret"]) is False
    else:
        with pytest.raises(WebhookSignatureError):
            parse_webhook(BODY, None, VECTOR["secret"])  # type: ignore[arg-type]


def test_several_v1_parts_during_a_rotation(at_delivery_time: None) -> None:
    t_part, v1_part = VECTOR["signature"].split(",")
    other = "v1=" + "0" * 64
    assert verify_webhook(BODY, f"{t_part},{other},{v1_part}", VECTOR["secret"]) is True
    assert verify_webhook(BODY, f"{t_part},{v1_part},{other}", VECTOR["secret"]) is True
    assert parse_webhook(BODY, f"{t_part},{other},{v1_part}", VECTOR["secret"]).data.code == "482913"
    assert verify_webhook(BODY, f"{t_part},{other},{other}", VECTOR["secret"]) is False
    assert verify_webhook(BODY, ",".join([t_part, *[other] * 4, v1_part]), VECTOR["secret"]) is True  # 5
    assert verify_webhook(BODY, ",".join([t_part, *[other] * 5, v1_part]), VECTOR["secret"]) is False  # 6
    assert verify_webhook(BODY, f"{t_part},{t_part},{v1_part}", VECTOR["secret"]) is False  # repeated t
    assert verify_webhook(BODY, f"{t_part},{v1_part},v1=xyz", VECTOR["secret"]) is False  # one malformed v1


@pytest.mark.parametrize(("offset", "expected"), [(300, True), (-300, True), (301, False), (-301, False)])
def test_tolerance_in_the_past_and_future(monkeypatch: pytest.MonkeyPatch, offset: int, expected: bool) -> None:
    monkeypatch.setattr(_core, "_now", lambda: T + offset)
    assert verify_webhook(BODY, VECTOR["signature"], VECTOR["secret"]) is expected
    assert verify_webhook(BODY, VECTOR["signature"], VECTOR["secret"], tolerance=400) is True


@pytest.mark.parametrize(
    "header",
    [
        "",
        "garbage",
        "t=,v1=" + "0" * 64,
        "v1=" + "0" * 64,
        "t=1795874592",
        "t=abc,v1=" + "0" * 64,
        "t=1795874592,v1=" + "0" * 63,
        "t=1795874592,v1=" + "G" * 64,
        "t=1795874592,t=1795874592,v1=" + "0" * 64,
        "t=-1795874592,v1=" + "0" * 64,
    ],
)
def test_malformed_header_is_false(at_delivery_time: None, header: str) -> None:
    assert verify_webhook(BODY, header, VECTOR["secret"]) is False


def test_parts_in_any_order_and_unknown_parts(at_delivery_time: None) -> None:
    t_part, v1_part = VECTOR["signature"].split(",")
    assert verify_webhook(BODY, f"{v1_part}, v0=old, {t_part}", VECTOR["secret"]) is True


def test_str_body_is_a_type_error() -> None:
    with pytest.raises(TypeError, match="raw request body"):
        verify_webhook(BODY.decode(), VECTOR["signature"], VECTOR["secret"])  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        verify_webhook(None, VECTOR["signature"], VECTOR["secret"])  # type: ignore[arg-type]


def test_parse_webhook(at_delivery_time: None) -> None:
    event = parse_webhook(BODY, VECTOR["signature"], VECTOR["secret"])
    assert event.event == "message.received" and event.test is False
    assert event.created_at.tzinfo is not None
    assert event.data.code == "482913"
    assert event.data.to == "signup.kd34@pluh.app"
    assert event.data.subject is not None and not event.data.subject.isascii()


def test_parse_webhook_checks_the_signature(at_delivery_time: None) -> None:
    with pytest.raises(WebhookSignatureError):
        parse_webhook(changed_byte(BODY), VECTOR["signature"], VECTOR["secret"])
    with pytest.raises(WebhookSignatureError):
        parse_webhook(BODY, "garbage", VECTOR["secret"])
    with pytest.raises(TypeError):
        parse_webhook(BODY.decode(), VECTOR["signature"], VECTOR["secret"])  # type: ignore[arg-type]


def signed(body: bytes, secret: str = SECRET_IN_TEST) -> str:
    return f"t={T},v1=" + _core.hmac.new(secret.encode(), f"{T}.".encode() + body, "sha256").hexdigest()


def test_parse_webhook_test_event_and_bad_json(at_delivery_time: None) -> None:
    data = json.loads(BODY)
    data["test"] = True
    body = json.dumps(data).encode()
    assert parse_webhook(body, signed(body), SECRET_IN_TEST).test is True
    for bad in (b"not json", b"[]", b'{"event": "message.received"}'):
        with pytest.raises(MailFetchError, match="Unexpected response") as caught:
            parse_webhook(bad, signed(bad), SECRET_IN_TEST)
        assert not isinstance(caught.value, WebhookSignatureError)
