"""Both clients against the local fake API: every test runs once with MailFetch and once with AsyncMailFetch."""

from __future__ import annotations

import base64
import socket
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from conftest import TEST_KEY, FakeClock, error_json, item_json, me_json, message_json
from fake_api import Answer, FakeAPI, Recorded

from mailfetch import (
    APIError,
    AuthenticationError,
    MailFetchConnectionError,
    MailFetchError,
    NotFoundError,
    RateLimitError,
    WaitTimeout,
    __version__,
    _core,
)

Make = Callable[..., Any]
TO = "signup-x7k2m9qa.kd34@pluh.app"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


# ---------------------------------------------------------------- construction and HTTP details


def test_key_from_environment(monkeypatch: pytest.MonkeyPatch, make: Make, server: FakeAPI) -> None:
    monkeypatch.setenv("MAILFETCH_KEY", TEST_KEY)
    server.answer(json={"domains": ["pluh.app"]})
    with make(server.url, api_key=None) as mf:
        assert mf.domains() == ["pluh.app"]
    assert server.requests[0].headers["authorization"] == f"Bearer {TEST_KEY}"


def test_missing_key(make: Make) -> None:
    with pytest.raises(MailFetchError, match="MAILFETCH_KEY"):
        make("https://api.mailfetch.dev", api_key=None)


def test_headers(mf: Any, server: FakeAPI) -> None:
    server.answer(json=me_json())
    me = mf.me()
    assert me.account_code == "kd34"
    sent = server.requests[0]
    assert (sent.method, sent.path) == ("GET", "/v1/me")
    assert sent.headers["user-agent"] == f"mailfetch-python/{__version__}"
    assert sent.headers["authorization"] == f"Bearer {TEST_KEY}"
    assert "proxy-authorization" not in sent.headers
    assert TEST_KEY not in sent.target


def test_netrc_does_not_replace_authorization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mf: Any, server: FakeAPI
) -> None:
    netrc = tmp_path / "netrc"
    netrc.write_text("machine 127.0.0.1 login someone password other\n")
    netrc.chmod(0o600)
    monkeypatch.setenv("NETRC", str(netrc))
    server.answer(json={"domains": []})
    mf.domains()
    assert server.requests[0].headers["authorization"] == f"Bearer {TEST_KEY}"


def test_redirect_is_not_followed(mf: Any, server: FakeAPI) -> None:
    server.answer(status=302, headers={"Location": f"{server.url}/elsewhere"})
    with pytest.raises(APIError) as caught:
        mf.domains()
    assert caught.value.status == 302
    assert len(server.requests) == 1


def test_repr_and_errors_never_show_the_key(mf: Any, server: FakeAPI) -> None:
    assert TEST_KEY not in repr(mf)
    server.answer(status=401, json=error_json("unauthorized"))
    with pytest.raises(AuthenticationError) as caught:
        mf.me()
    assert TEST_KEY not in str(caught.value) and TEST_KEY not in repr(caught.value)


def test_read_timeout(monkeypatch: pytest.MonkeyPatch, mf: Any, server: FakeAPI) -> None:
    monkeypatch.setattr(_core, "READ_TIMEOUT", 0.1)
    for _ in range(3):
        server.answer(json={"domains": []}, delay=0.3)
    with pytest.raises(MailFetchConnectionError) as caught:
        mf.domains()
    assert TEST_KEY not in str(caught.value)
    assert caught.value.__cause__ is None and caught.value.__context__ is None


def test_garbage_response_is_a_connection_error(mf: Any, server: FakeAPI) -> None:
    for _ in range(3):
        server.answer(raw=b"this is not HTTP\r\n\r\n")
    with pytest.raises(MailFetchConnectionError):
        mf.domains()


def test_unreachable_server(make: Make, clock: FakeClock) -> None:
    mf = make(f"http://127.0.0.1:{free_port()}")
    with pytest.raises(MailFetchConnectionError) as caught:
        mf.me()
    assert clock.sleeps == [0.5, 1.0]
    assert TEST_KEY not in str(caught.value)


def test_closed_client(mf: Any, server: FakeAPI) -> None:
    server.answer(json=me_json())
    mf.new_address()  # caches me()
    mf.close()
    mf.close()  # twice is fine
    calls = [
        mf.me,
        mf.domains,
        mf.new_address,
        lambda: mf.wait(TO),
        lambda: mf.messages.list(),
        lambda: mf.messages.get("m"),
        lambda: mf.messages.raw("m"),
        lambda: mf.messages.attachment("m", "a"),
        lambda: mf.messages.delete("m"),
        lambda: mf.messages.delete_all(TO),
        lambda: mf.addresses.claim("john", "pluh.app"),
        lambda: mf.addresses.list(),
        lambda: mf.addresses.release("john@pluh.app"),
        lambda: mf.webhooks.create("https://example.com/hook"),
        lambda: mf.webhooks.list(),
        lambda: mf.webhooks.delete("whk_1"),
        lambda: mf.webhooks.enable("whk_1"),
        lambda: mf.webhooks.test("whk_1"),
        lambda: mf.webhooks.deliveries("whk_1"),
        lambda: mf.webhooks.retry("whk_1", "dlv_1"),
        lambda: mf.stream(to=TO),
    ]
    for call in calls:
        with pytest.raises(MailFetchError, match="the client is closed"):
            call()
    assert len(server.requests) == 1


# ---------------------------------------------------------------- proxies


def test_https_proxy_from_environment(monkeypatch: pytest.MonkeyPatch, make: Make, proxy: FakeAPI) -> None:
    monkeypatch.setenv("HTTPS_PROXY", proxy.url.replace("http://", "http://user:pw%2Fsecret@"))
    for _ in range(3):
        proxy.answer(status=403)  # the proxy refuses the tunnel
    mf = make("https://api.mailfetch.invalid")
    with pytest.raises(MailFetchConnectionError) as caught:
        mf.domains()
    connect = proxy.requests[0]
    assert (connect.method, connect.target) == ("CONNECT", "api.mailfetch.invalid:443")
    assert connect.headers["proxy-authorization"] == "Basic " + base64.b64encode(b"user:pw/secret").decode()
    assert "authorization" not in connect.headers  # the API key never goes to the proxy
    assert "secret" not in str(caught.value)


def test_http_proxy_with_credentials(monkeypatch: pytest.MonkeyPatch, make: Make, proxy: FakeAPI) -> None:
    monkeypatch.setenv("HTTP_PROXY", proxy.url.replace("http://", "http://user:secret@"))
    proxy.answer(json={"domains": ["pluh.app"]})
    mf = make("http://api.mailfetch.invalid")
    assert mf.domains() == ["pluh.app"]
    sent = proxy.requests[0]
    assert sent.target == "http://api.mailfetch.invalid/v1/domains"
    assert sent.headers["proxy-authorization"] == "Basic " + base64.b64encode(b"user:secret").decode()


def test_no_proxy_goes_direct(monkeypatch: pytest.MonkeyPatch, mf: Any, server: FakeAPI, proxy: FakeAPI) -> None:
    monkeypatch.setenv("HTTP_PROXY", proxy.url.replace("http://", "http://user:secret@"))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    server.answer(json={"domains": []})
    mf.domains()
    assert proxy.requests == []
    assert "proxy-authorization" not in server.requests[0].headers  # proxy credentials never go to the API


def test_proxy_credentials_not_in_errors(monkeypatch: pytest.MonkeyPatch, make: Make) -> None:
    monkeypatch.setenv("HTTP_PROXY", f"http://user:secret@127.0.0.1:{free_port()}")
    mf = make("http://api.mailfetch.invalid")
    with pytest.raises(MailFetchConnectionError) as caught:
        mf.domains()
    assert "secret" not in str(caught.value)
    assert "secret" not in repr(mf)


@pytest.mark.parametrize(
    ("variable", "scheme"), [("ALL_PROXY", "socks5"), ("HTTP_PROXY", "socks4"), ("HTTP_PROXY", "ftp")]
)
def test_unsupported_proxy_scheme(
    monkeypatch: pytest.MonkeyPatch, make: Make, server: FakeAPI, clock: FakeClock, variable: str, scheme: str
) -> None:
    monkeypatch.setenv(variable, f"{scheme}://user:secret@127.0.0.1:1080")
    mf = make(server.url)
    with pytest.raises(MailFetchError) as caught:
        mf.domains()
    assert type(caught.value) is MailFetchError  # a configuration mistake, never retried
    assert scheme in str(caught.value) and variable in str(caught.value)
    assert "secret" not in str(caught.value)
    assert server.requests == [] and clock.sleeps == []
    with pytest.raises(MailFetchError, match=scheme):
        mf.wait(TO, timeout=300)  # not repeated until the deadline


# ---------------------------------------------------------------- retries


def test_get_retried_after_503_and_cut(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(status=503, body=b"deploying")
    server.answer(cut=True)
    server.answer(json={"domains": ["pluh.app"]})
    assert mf.domains() == ["pluh.app"]
    assert clock.sleeps == [0.5, 1.0]


def test_three_cuts_raise(mf: Any, server: FakeAPI) -> None:
    for _ in range(3):
        server.answer(cut=True)
    with pytest.raises(MailFetchConnectionError):
        mf.domains()
    assert len(server.requests) == 3


def test_retryable_false_is_not_retried(mf: Any, server: FakeAPI) -> None:
    server.answer(status=500, json=error_json("attachment_mismatch", retryable=False))
    with pytest.raises(APIError) as caught:
        mf.messages.attachment("msg_1", "att_1")
    assert caught.value.code == "attachment_mismatch"
    assert len(server.requests) == 1


def test_claim_retried_after_429(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(status=429, json=error_json("rate_limited", True, 2), headers={"Retry-After": "2"})
    server.answer(status=201, json=_address_json())
    address = mf.addresses.claim("john", "pluh.app")
    assert address.address == "john@pluh.app"
    assert clock.sleeps == [2]
    assert [r.body for r in server.requests] == [b'{"local": "john", "domain": "pluh.app"}'] * 2


def test_delete_resent_after_503_then_404_is_success(mf: Any, server: FakeAPI) -> None:
    server.answer(status=503, body=b"deploying")
    server.answer(status=404, json=error_json("not_found"))
    mf.messages.delete("msg_1")
    assert [r.method for r in server.requests] == ["DELETE", "DELETE"]


def test_delete_404_after_429_raises(mf: Any, server: FakeAPI) -> None:
    server.answer(status=429, json=error_json("rate_limited", True, 1))
    server.answer(status=404, json=error_json("not_found"))
    with pytest.raises(NotFoundError):
        mf.messages.delete("msg_1")


def test_delete_404_on_first_attempt_raises(mf: Any, server: FakeAPI) -> None:
    server.answer(status=404, json=error_json("not_found"))
    with pytest.raises(NotFoundError):
        mf.messages.delete("msg_1")


# ---------------------------------------------------------------- new_address


def test_new_address_calls_me_once(mf: Any, server: FakeAPI) -> None:
    server.answer(json=me_json())
    first = mf.new_address("signup")
    second = mf.new_address("reset")
    assert first.startswith("signup-") and first.endswith(".kd34@pluh.app")
    assert second.startswith("reset-")
    assert len(server.requests) == 1


def test_new_address_invalid_tag_sends_nothing(mf: Any, server: FakeAPI) -> None:
    with pytest.raises(ValueError):
        mf.new_address("SignUp")
    assert server.requests == []


def test_new_address_empty_tag_sends_nothing(mf: Any, server: FakeAPI) -> None:
    with pytest.raises(ValueError, match="tag must not be empty"):
        mf.new_address("")
    assert server.requests == []


def test_long_retry_after_reaches_the_caller(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(status=429, json=error_json("rate_limited", True, 61))
    with pytest.raises(RateLimitError) as caught:
        mf.domains()
    assert caught.value.retry_after == 61
    assert clock.sleeps == []
    assert len(server.requests) == 1


def test_new_address_unknown_domain(mf: Any, server: FakeAPI) -> None:
    server.answer(json=me_json())
    with pytest.raises(ValueError):
        mf.new_address(domain="unknown.invalid")


# ---------------------------------------------------------------- wait


def test_wait_returns_at_once_without_since(mf: Any, server: FakeAPI) -> None:
    server.answer(json=message_json())
    message = mf.wait(TO)
    assert message.code == "482913"
    assert message.text == "Your code is 482913."
    assert server.requests[0].params == {"to": TO, "timeout": "30"}


def test_wait_204_then_200_with_the_same_since(mf: Any, server: FakeAPI) -> None:
    server.answer(status=204)
    server.answer(json=message_json())
    since = datetime(2026, 11, 28, 14, 0, tzinfo=UTC)
    mf.wait(TO, since=since, timeout=60, from_="Example", subject="code")
    assert [r.params for r in server.requests] == [
        {"to": TO, "since": "2026-11-28T14:00:00.000Z", "timeout": "60", "from": "Example", "subject": "code"}
    ] * 2


def test_wait_retries_cut_and_5xx_with_the_same_since(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(cut=True)
    server.answer(status=502, body=b"<html>Bad Gateway</html>")
    server.answer(status=500, json=error_json("internal_error", retryable=True))
    server.answer(json=message_json())
    since = datetime(2026, 11, 28, 14, 0, tzinfo=UTC)
    mf.wait(TO, since=since, timeout=10)
    assert {r.params["since"] for r in server.requests} == {"2026-11-28T14:00:00.000Z"}
    assert clock.sleeps == [1.0, 1.0, 1.0]


def test_wait_longer_than_60_seconds(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    def pass_time(request: Recorded) -> None:
        clock.now += int(request.params["timeout"])

    for _ in range(3):
        server.answer(status=204, before=pass_time)
    with pytest.raises(WaitTimeout) as caught:
        mf.wait(TO, timeout=150)
    assert [r.params["timeout"] for r in server.requests] == ["60", "60", "30"]
    assert str(caught.value) == f"No email to {TO} within 150 seconds"
    assert caught.value.__cause__ is None


def test_wait_seconds_are_rounded_up(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    def pass_time(request: Recorded) -> None:
        clock.now += 0.3

    server.answer(status=204, before=pass_time)
    with pytest.raises(WaitTimeout):
        mf.wait(TO, timeout=0.3)
    assert server.requests[0].params["timeout"] == "1"


def test_wait_timeout_names_the_last_error(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(status=204, before=lambda r: setattr(clock, "now", clock.now + 3))
    server.answer(status=429, json=error_json("rate_limited", True, 5))
    with pytest.raises(WaitTimeout) as caught:
        mf.wait(TO, timeout=5)
    assert clock.sleeps == [2.0]  # 429 asked for 5 s, but only 2 s were left
    assert "within 5 seconds; last error: 429 rate_limited" in str(caught.value)
    assert isinstance(caught.value.__cause__, APIError)


def test_wait_raises_other_errors_at_once(mf: Any, server: FakeAPI) -> None:
    server.answer(status=401, json=error_json("unauthorized"))
    with pytest.raises(AuthenticationError):
        mf.wait(TO, timeout=120)
    assert len(server.requests) == 1


def test_wait_after_returns_the_next_email(mf: Any, server: FakeAPI) -> None:
    """Sign-up, then password reset on one address: the second wait must not return the sign-up email again."""
    signup = message_json(id="msg_signup", received_at="2026-11-28T14:03:11.123Z")
    reset = message_json(id="msg_reset", received_at="2026-11-28T14:03:15.000Z")
    inbox = [signup]

    def mailbox(request: Recorded) -> Answer:
        """Like the API: the newest message at or after since; without since, everything here is recent enough."""
        since = _core.parse_time(request.params.get("since", "2026-11-28T14:00:00Z"))
        found = [m for m in inbox if _core.parse_time(m["received_at"]) >= since]
        answer = Answer(json=found[-1]) if found else Answer(status=204)
        if len(inbox) == 1 and request.params.get("since"):
            inbox.append(reset)  # the reset email arrives while the second wait is open
        return answer

    for _ in range(3):
        server.respond_with(mailbox)
    first = mf.wait(TO)
    assert first.id == "msg_signup"
    second = mf.wait(TO, after=first)
    assert second.id == "msg_reset"
    since = "2026-11-28T14:03:11.124Z"
    assert [r.params.get("since") for r in server.requests] == [None, since, since]


def test_wait_after_and_since_together(mf: Any, server: FakeAPI) -> None:
    first = _core.message_from_json(message_json())
    with pytest.raises(ValueError):
        mf.wait(TO, after=first, since=datetime.now(UTC))
    assert server.requests == []


# ---------------------------------------------------------------- messages


def test_list_follows_pages(mf: Any, server: FakeAPI) -> None:
    server.answer(json={"messages": [item_json(id="m1"), item_json(id="m2")], "next_cursor": "c1"})
    server.answer(json={"messages": [item_json(id="m3")], "next_cursor": None})
    messages = list(mf.messages.list(to=TO))
    assert [m.id for m in messages] == ["m1", "m2", "m3"]
    assert all(m.text is None and m.html is None and m.headers is None for m in messages)
    assert server.requests[0].params == {"to": TO, "limit": "100"}
    assert server.requests[1].params == {"to": TO, "limit": "100", "cursor": "c1"}


def test_list_limit_is_the_total(mf: Any, server: FakeAPI) -> None:
    server.answer(json={"messages": [item_json(id=f"m{i}") for i in range(3)], "next_cursor": "c1"})
    server.answer(json={"messages": [item_json(id=f"n{i}") for i in range(2)], "next_cursor": "c2"})
    messages = list(mf.messages.list(tag="signup", limit=5))
    assert len(messages) == 5
    assert [r.params["limit"] for r in server.requests] == ["5", "2"]


def test_list_validates_before_iterating(mf: Any) -> None:
    with pytest.raises(ValueError):
        mf.messages.list(since=datetime(2026, 1, 1))
    with pytest.raises(ValueError):
        mf.messages.list(limit=0)


def test_get_with_headers(mf: Any, server: FakeAPI) -> None:
    server.answer(json=message_json(headers={"subject": ["Your verification code"]}))
    message = mf.messages.get("msg_1", headers=True)
    assert message.headers == {"subject": ["Your verification code"]}
    assert (server.requests[0].path, server.requests[0].params) == ("/v1/messages/msg_1", {"include": "headers"})


def test_raw_and_attachment_are_bytes(mf: Any, server: FakeAPI) -> None:
    server.answer(body=b"From: a\r\n\r\nbody", headers={"Content-Type": "message/rfc822"})
    server.answer(body=b"%PDF-1.7", headers={"Content-Type": "application/pdf"})
    assert mf.messages.raw("msg_1") == b"From: a\r\n\r\nbody"
    assert mf.messages.attachment("msg_1", "att_1") == b"%PDF-1.7"
    assert [r.path for r in server.requests] == ["/v1/messages/msg_1/raw", "/v1/messages/msg_1/attachments/att_1"]


def test_delete_all(mf: Any, server: FakeAPI) -> None:
    server.answer(status=204)
    assert mf.messages.delete_all(TO) is None
    sent = server.requests[0]
    assert (sent.method, sent.path, sent.params) == ("DELETE", "/v1/messages", {"to": TO})


# ---------------------------------------------------------------- addresses


def _address_json() -> dict[str, str]:
    return {
        "id": "adr_1",
        "address": "john@pluh.app",
        "local": "john",
        "domain": "pluh.app",
        "created_at": "2026-11-28T10:15:00Z",
    }


def test_addresses_list_and_release(mf: Any, server: FakeAPI) -> None:
    server.answer(json={"addresses": [_address_json()]})
    server.answer(status=204)
    [address] = mf.addresses.list()
    assert address.created_at == datetime(2026, 11, 28, 10, 15, tzinfo=UTC)
    mf.addresses.release(address.address)
    assert (server.requests[1].method, server.requests[1].target) == ("DELETE", "/v1/addresses/john%40pluh.app")
