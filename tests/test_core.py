"""The shared module without I/O."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, timezone

import pytest
from conftest import TEST_KEY, item_json, me_json, message_json

from mailfetch import (
    APIError,
    AuthenticationError,
    ConflictError,
    LimitReachedError,
    MailFetchConnectionError,
    MailFetchError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    ValidationError,
    _core,
)

# ---------------------------------------------------------------- tags and addresses


@pytest.mark.parametrize("tag", ["test", "a", "sign_up", "a.b.c", "x" * 31, "0-9", "-x"])
def test_valid_tags(tag: str) -> None:
    _core.check_tag(tag)


@pytest.mark.parametrize("tag", ["x" * 32, "Signup", "a..b", ".a", "sign up", "ü", "a@b", "a+b"])
def test_invalid_tags(tag: str) -> None:
    with pytest.raises(ValueError):
        _core.check_tag(tag)


def test_empty_tag() -> None:
    with pytest.raises(ValueError, match="tag must not be empty"):
        _core.check_tag("")


def test_make_address_shape() -> None:
    me = _core.me_from_json(me_json())
    address = _core.make_address("signup", me, None)
    assert re.fullmatch(r"signup-[a-z0-9]{8}\.kd34@pluh\.app", address)
    assert _core.make_address("signup", me, None) != address


def test_make_address_rejects_unknown_domain() -> None:
    me = _core.me_from_json(me_json())
    with pytest.raises(ValueError, match="not one of your mail domains"):
        _core.make_address("signup", me, "other.invalid")


# ---------------------------------------------------------------- since and after


def test_since_is_utc_milliseconds_rounded_down() -> None:
    since = datetime(2026, 11, 28, 12, 0, 0, 123999, tzinfo=timezone(timedelta(hours=2)))
    assert _core.format_since(since) == "2026-11-28T10:00:00.123Z"


def test_naive_since_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        _core.format_since(datetime(2026, 11, 28, 12, 0))


def test_after_is_one_millisecond_later() -> None:
    first = _core.message_from_json(message_json())
    assert _core.wait_since(first, None) == "2026-11-28T14:03:11.124Z"


def test_after_and_since_together_are_rejected() -> None:
    first = _core.message_from_json(message_json())
    with pytest.raises(ValueError, match="not both"):
        _core.wait_since(first, datetime.now(UTC))


def test_no_since_sends_none() -> None:
    assert _core.wait_since(None, None) is None


# ---------------------------------------------------------------- URLs


def test_query_and_path_encoding() -> None:
    request = _core.list_messages_request(
        to="a+b@pluh.app", tag=None, domain=None, from_="Jane Doe", subject="ü", since=None, page_size=5, cursor=None
    )
    url = _core.build_url("https://api.test", request)
    assert url == "https://api.test/v1/messages?to=a%2Bb%40pluh.app&from=Jane%20Doe&subject=%C3%BC&limit=5"
    release = _core.release_request("john@pluh.app")
    assert release.path == "/v1/addresses/john%40pluh.app"
    assert _core.get_message_request("msg/1", headers=False).path == "/v1/messages/msg%2F1"


def test_empty_ids_are_rejected() -> None:
    with pytest.raises(ValueError):
        _core.get_message_request("", headers=False)
    with pytest.raises(ValueError):
        _core.delete_all_request("")


# ---------------------------------------------------------------- parsing


def test_message_parsing_ignores_unknown_fields() -> None:
    message = _core.message_from_json(message_json(new_field=1))
    assert message.code == "482913"
    assert message.link == "https://pluh.app/verify?token=abc123"
    assert message.from_.address == "no-reply@pluh.app"
    assert message.received_at == datetime(2026, 11, 28, 14, 3, 11, 123000, tzinfo=UTC)
    assert message.headers is None


def test_listed_message_has_no_text() -> None:
    message = _core.message_from_json(item_json())
    assert (message.text, message.html, message.headers) == (None, None, None)


def test_empty_codes_and_links() -> None:
    message = _core.message_from_json(message_json(codes=[], links=[]))
    assert (message.code, message.link) == (None, None)


def test_me_limits_is_a_dict() -> None:
    me = _core.me_from_json(me_json(limits={"emails_per_day": 100, "something_new": 7}))
    assert me.limits == {"emails_per_day": 100, "something_new": 7}
    assert me.usage.month_resets_at.tzinfo is not None


def test_unexpected_body_is_a_mailfetch_error() -> None:
    with pytest.raises(MailFetchError, match="Unexpected response"):
        _core.parse_body(b"<html>", _core.me_from_json)
    with pytest.raises(MailFetchError, match="Unexpected response"):
        _core.parse_body(b"{}", _core.me_from_json)


# ---------------------------------------------------------------- errors


def _response(status: int, body: bytes, headers: dict[str, str] | None = None) -> _core.Response:
    return _core.Response(status, headers or {}, body)


def _api_body(code: str, retryable: bool = False, retry_after: int | None = None) -> bytes:
    import json

    error = {"code": code, "message": "m", "retryable": retryable, "retry_after": retry_after}
    return json.dumps({"error": error, "request_id": "req_1"}).encode()


@pytest.mark.parametrize(
    ("status", "cls"),
    [
        (401, AuthenticationError),
        (402, LimitReachedError),
        (403, PermissionDeniedError),
        (404, NotFoundError),
        (405, APIError),
        (409, ConflictError),
        (422, ValidationError),
        (429, RateLimitError),
        (500, APIError),
    ],
)
def test_error_classes(status: int, cls: type[APIError]) -> None:
    error = _core.error_from_response(_response(status, _api_body("some_code")))
    assert type(error) is cls
    assert (error.status, error.code, error.request_id) == (status, "some_code", "req_1")


def test_success_is_no_error() -> None:
    assert _core.error_from_response(_response(204, b"")) is None


def test_non_json_502_is_an_api_error() -> None:
    error = _core.error_from_response(_response(502, b"<html>Bad Gateway</html>", {"x-request-id": "req_x"}))
    assert type(error) is APIError
    assert (error.status, error.code, error.retryable, error.request_id) == (502, "http_502", True, "req_x")


def test_rate_limit_retry_after() -> None:
    error = _core.error_from_response(_response(429, _api_body("rate_limited", True, 2)))
    assert isinstance(error, RateLimitError)
    assert error.retry_after == 2


# ---------------------------------------------------------------- retries

GET = _core.me_request()
DELETE = _core.delete_message_request("msg_1")
CLAIM = _core.claim_request("john", "pluh.app")
NOT_RESENDABLE = _core.Request("POST", "/v1/webhooks", body=b"{}", resend=False)
CUT = MailFetchConnectionError("cut")


def _error(status: int, code: str = "x", retryable: bool = False, retry_after: float | None = None) -> APIError:
    return _core.ERROR_CLASSES.get(status, APIError)(status, code, "m", retryable, None, retry_after)


@pytest.mark.parametrize(
    ("request_", "attempt", "error", "expected"),
    [
        (GET, 1, CUT, 0.5),
        (GET, 2, CUT, 1.0),
        (GET, 3, CUT, None),
        (DELETE, 1, _error(503, retryable=True), 0.5),
        (CLAIM, 1, CUT, 0.5),
        (NOT_RESENDABLE, 1, CUT, None),
        (NOT_RESENDABLE, 1, _error(500, retryable=True), None),
        (NOT_RESENDABLE, 1, _error(429, retryable=True, retry_after=2), 2),
        (GET, 1, _error(429, retryable=True), 1.0),
        (GET, 1, _error(429, retryable=True, retry_after=60), 60),
        (GET, 1, _error(429, retryable=True, retry_after=61), None),
        (GET, 1, _error(500, "attachment_mismatch", retryable=False), None),
        (GET, 1, _error(404), None),
        (GET, 1, _error(401), None),
    ],
)
def test_retry_delay(request_: _core.Request, attempt: int, error: MailFetchError, expected: float | None) -> None:
    assert _core.retry_delay(request_, attempt, error) == expected


def test_delete_404_after_resend_is_done() -> None:
    not_found = _error(404)
    assert _core.is_done_delete(DELETE, not_found, resent=True)
    assert not _core.is_done_delete(DELETE, not_found, resent=False)
    assert not _core.is_done_delete(GET, not_found, resent=True)
    assert not _core.may_have_succeeded(_error(429))
    assert _core.may_have_succeeded(CUT)


# ---------------------------------------------------------------- wait arithmetic


@pytest.mark.parametrize(("left", "expected"), [(150, 60), (60, 60), (59.2, 60), (30, 30), (0.3, 1), (0, None)])
def test_wait_seconds(left: float, expected: int | None) -> None:
    assert _core.wait_seconds(1000 + left, 1000) == expected


def test_wait_read_timeout_is_longer_than_the_wait() -> None:
    assert _core.wait_read_timeout(60) > 60


def test_wait_retry_delay_never_passes_the_deadline() -> None:
    assert _core.wait_retry_delay(_error(429, retry_after=5), deadline=10, now=8.5) == 1.5
    assert _core.wait_retry_delay(CUT, deadline=10, now=0) == 1.0
    assert _core.wait_retry_delay(_error(502, retryable=True), deadline=10, now=9.8) == pytest.approx(0.2)
    assert _core.wait_retry_delay(_error(500, retryable=False), deadline=10, now=0) is None
    assert _core.wait_retry_delay(_error(422), deadline=10, now=0) is None


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True, "30"])
def test_bad_wait_timeout(timeout: object) -> None:
    with pytest.raises(ValueError):
        _core.check_wait_timeout(timeout)  # type: ignore[arg-type]


# ---------------------------------------------------------------- the API key


def test_api_key_resolution() -> None:
    assert _core.resolve_api_key(None, f" {TEST_KEY}\n") == TEST_KEY
    with pytest.raises(MailFetchError, match="No API key") as missing:
        _core.resolve_api_key(None, None)
    with pytest.raises(MailFetchError) as bad:
        _core.resolve_api_key("mf_live_a\nb", None)
    assert "mf_live_a" not in str(bad.value)
    assert "MAILFETCH_KEY" in str(missing.value)


def test_connection_error_text_is_redacted() -> None:
    error = _core.connection_error(GET, OSError(f"boom {TEST_KEY}"), (TEST_KEY,))
    assert TEST_KEY not in str(error)
    assert "GET /v1/me" in str(error)
