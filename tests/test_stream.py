"""stream(): the SSE parser and state in _core, and both clients against a local server that cuts the connection
at each point. Timings are small or injected: no test waits much longer than a second."""

from __future__ import annotations

import contextlib
import json
import threading
import time
from datetime import UTC, datetime
from typing import Any

import pytest
from clients import make_client
from conftest import TEST_KEY, FakeClock, error_json, item_json, message_json
from fake_api import Answer, FakeAPI, Recorded

from mailfetch import (
    AuthenticationError,
    MailFetchConnectionError,
    MailFetchError,
    NotFoundError,
    RateLimitError,
    WaitTimeout,
    _core,
    _sync,
)

TO = "signup-x7k2m9qa.kd34@pluh.app"
RETRY = b"retry: 3000\n\n"


def event(message_id: str, **changes: Any) -> bytes:
    data = json.dumps(item_json(id=message_id, **changes), ensure_ascii=False)
    return f"id: {message_id}\nevent: message.received\ndata: {data}\n\n".encode()


def stream(server: FakeAPI, *steps: tuple[Any, ...], **options: Any) -> None:
    server.answer(stream=list(steps), **options)


def ids(messages: list[Any]) -> list[str]:
    return [m.id for m in messages]


# ---------------------------------------------------------------- the parser (no I/O)

SAMPLE = (
    b": a comment\r\n"
    b"retry: 2500\r\n\r\n"
    b'id: msg_1\nevent: message.received\ndata: {"a":\n'
    b'data: "\xc3\xbc\xe2\x9c\x93"}\n\n'
    b"event: other.type\rdata: x\r\r"
    b"data:no space\r\n\r\n"
)


def parse(chunks: list[bytes]) -> tuple[list[_core.SSEEvent], _core.SSEParser]:
    parser = _core.SSEParser()
    events = [e for chunk in chunks for e in parser.feed(chunk)]
    return events, parser


def test_parser_sample() -> None:
    events, parser = parse([SAMPLE])
    assert events == [
        _core.SSEEvent("msg_1", "message.received", '{"a":\n"ü✓"}'),
        _core.SSEEvent(None, "other.type", "x"),
        _core.SSEEvent(None, "message", "no space"),
    ]
    assert parser.retry == 2.5


def test_parser_every_split_point() -> None:
    whole, _ = parse([SAMPLE])
    for cut in range(1, len(SAMPLE)):
        assert parse([SAMPLE[:cut], SAMPLE[cut:]])[0] == whole, cut
    assert parse([bytes([b]) for b in SAMPLE])[0] == whole  # one byte at a time, also inside "ü" and "✓"


def test_parser_details() -> None:
    events, parser = parse([b"\xef\xbb\xbfdata: bom\n\n", b"id: a\x00b\ndata: nul\n\n", b"retry: x\n\nid: 1\n\n"])
    assert events == [_core.SSEEvent(None, "message", "bom"), _core.SSEEvent(None, "message", "nul")]
    assert parser.retry is None and parser.has_line
    events, parser = parse([b"data: no end yet\n"])
    assert events == [] and parser.has_line
    assert not _core.SSEParser().has_line
    assert parse([b"retry: 1000\r"])[1].has_line is False  # a CR at the end may still become CRLF


def test_stream_message_ignores_other_types() -> None:
    assert _core.stream_message(_core.SSEEvent("1", "other", "{}")) is None
    message = _core.stream_message(_core.SSEEvent("m", "message.received", json.dumps(item_json(id="m"))))
    assert message is not None and message.id == "m" and message.text is None
    with pytest.raises(MailFetchError, match="Unexpected"):
        _core.stream_message(_core.SSEEvent("m", "message.received", "not json"))


# ---------------------------------------------------------------- the state (no I/O)


def test_state_seen_ids_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_core, "STREAM_SEEN_LIMIT", 3)
    state = _core.StreamState(TO, None)
    messages = [_core.message_from_json(item_json(id=f"m{i}")) for i in range(5)]
    assert [state.accept(m) for m in messages[:4]] == [True] * 4
    assert state.accept(messages[3]) is False and state.last_id == "m3"
    assert state.accept(messages[0]) is True  # forgotten: only the last 3 are kept


def test_state_gap_and_date() -> None:
    state = _core.StreamState(TO, None)
    state.on_open("Sat, 28 Nov 2026 14:03:11 GMT")
    assert state.since == datetime(2026, 11, 28, 14, 3, 10, tzinfo=UTC)
    assert not state.needs_gap_fill()  # the first connection
    state.begin_reconnect()
    state.on_open("Sat, 28 Nov 2026 14:09:00 GMT")
    assert state.needs_gap_fill() and state.since == datetime(2026, 11, 28, 14, 3, 10, tzinfo=UTC)
    assert state.gap_request(None).params == {"to": TO, "since": "2026-11-28T14:03:10.000Z", "limit": "100"}
    state.accept(_core.message_from_json(item_json(id="m1")))  # a live event before the list was read
    state.begin_reconnect()
    assert state.needs_gap_fill()  # still pending until the gap fill finished
    state.gap_filled()
    state.begin_reconnect()
    assert not state.needs_gap_fill()  # a message was handled: Last-Event-ID covers the rest
    no_date = _core.StreamState(TO, None)
    no_date.on_open(None)
    no_date.begin_reconnect()
    no_date.on_open("garbage")
    assert no_date.since is None and not no_date.needs_gap_fill()


def test_state_reconnect_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    state = _core.StreamState(TO, None)
    cut = MailFetchConnectionError("cut")
    limited = _core.ERROR_CLASSES[429](429, "rate_limited", "m", True, None)
    assert [state.reconnect_delay(limited, 0) for _ in range(4)] == [1.0, 2.0, 4.0, None]
    state = _core.StreamState(TO, None)
    state.retry = 1.5
    assert state.reconnect_delay(cut, 100) == 1.5
    assert state.reconnect_delay(cut, 159.9) == 1.5
    assert state.reconnect_delay(cut, 160) is None
    assert isinstance(state.gave_up(cut), MailFetchConnectionError)
    assert state.final_cause(cut, cut) is None and state.final_cause(state.gave_up(cut), cut) is cut
    server_error = _core.ERROR_CLASSES.get(503, _core.APIError)(503, "http_503", "m", True, None)
    assert isinstance(state.gave_up(server_error), MailFetchConnectionError)
    assert state.gave_up(limited) is limited
    for status in (401, 403, 404, 422):
        assert state.reconnect_delay(_core.ERROR_CLASSES[status](status, "x", "m", False, None), 0) is None
    assert state.reconnect_delay(_core.ERROR_CLASSES.get(500, _core.APIError)(500, "x", "m", True, None), 0) == 1.5
    state.on_open(None)
    assert state.outage_started is None and state.rate_limited == 0


def test_state_a_damaged_id_is_never_sent() -> None:
    state = _core.StreamState(TO, None)
    state.on_open("Sat, 28 Nov 2026 14:03:11 GMT")
    for damaged in ("m\ufffd", "m\x07", "", None):
        assert state.handle(_core.SSEEvent(damaged, "message.received", "{}")) is None
        assert state.last_id is None  # not a header value: it would break every reconnect
    assert state.take_error() is not None and state.take_error() is None


@pytest.mark.parametrize("data", [json.dumps(item_json(received_at="0001-01-01T00:00:00+14:00")), "[" * 100_000])
def test_state_any_unreadable_event_is_a_mailfetch_error(data: str) -> None:
    state = _core.StreamState(TO, None)
    assert state.handle(_core.SSEEvent("m1", "message.received", data)) is None
    assert isinstance(state.take_error(), MailFetchError) and state.last_id == "m1"


def test_state_a_readable_copy_of_an_unreadable_event_is_returned() -> None:
    state = _core.StreamState(TO, None)
    assert state.handle(_core.SSEEvent("m1", "message.received", "{}")) is None
    assert state.handle(_core.SSEEvent("m1", "message.received", json.dumps(item_json(id="m1")))) is not None


# ---------------------------------------------------------------- both clients


@pytest.mark.parametrize("chunked", [True, False])
def test_events_arrive_at_once(mf: Any, server: FakeAPI, chunked: bool) -> None:
    stream(server, ("send", RETRY), ("pause", 0.05), ("send", event("m1")), ("hold", 2), chunked=chunked)
    with mf.stream(to=TO) as events:
        started = time.monotonic()
        message = next(events)
        assert time.monotonic() - started < 0.5  # not waiting for a buffer to fill
    assert message.id == "m1" and message.text is None and message.code == "482913"
    sent = server.requests[0]
    assert (sent.path, sent.params) == ("/v1/stream", {"to": TO})
    assert sent.headers["accept"] == "text/event-stream"
    assert sent.headers["accept-encoding"] == "identity"
    assert "last-event-id" not in sent.headers
    assert server.disconnected.wait(1)


def test_enter_waits_for_the_first_line(mf: Any, server: FakeAPI) -> None:
    stream(server, ("pause", 0.2), ("send", RETRY), ("hold", 2))
    started = time.monotonic()
    with mf.stream(tag="signup"):
        assert time.monotonic() - started >= 0.15
    assert server.requests[0].params == {"tag": "signup"}


def test_no_first_line_is_a_connection_error(monkeypatch: pytest.MonkeyPatch, mf: Any, server: FakeAPI) -> None:
    monkeypatch.setattr(_core, "STREAM_OPEN_TIMEOUT", 0.2)
    stream(server, ("hold", 2))
    with pytest.raises(MailFetchConnectionError, match="sent nothing"), mf.stream(to=TO):
        pass
    assert server.disconnected.wait(1)


def test_next_then_for_returns_only_the_new_one(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY + event("m1")), ("pause", 0.15), ("send", event("m2")), ("hold", 2))
    with mf.stream(to=TO) as events:
        assert next(events).id == "m1"
        for message in events:
            assert message.id == "m2"
            break
    assert len(server.requests) == 1


def test_timeout_then_the_same_stream_continues(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("pause", 0.45), ("send", event("m1")), ("hold", 2))
    with mf.stream(to=TO, timeout=0.3) as events:
        started = time.monotonic()
        with pytest.raises(WaitTimeout, match="within 0.3 seconds"):
            next(events)
        assert 0.25 < time.monotonic() - started < 0.45
        assert next(events).id == "m1"
    assert len(server.requests) == 1  # the same connection


def test_other_events_and_comments_are_ignored(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY + b": ping\n\nevent: other\ndata: {}\n\n" + event("m1")), ("hold", 2))
    with mf.stream(to=TO) as events:
        assert next(events).id == "m1"


def test_cut_after_an_event(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    stream(server, ("send", b"retry: 1500\n\n" + event("m1") + event("m2")), ("hold", 2))  # m1 replayed
    with mf.stream(to=TO) as events:
        assert ids([next(events), next(events)]) == ["m1", "m2"]
    assert server.requests[1].headers["last-event-id"] == "m1"
    assert clock.sleeps == [3.0]


def test_cut_inside_an_event(mf: Any, server: FakeAPI) -> None:
    second = event("m2")
    stream(server, ("send", RETRY + event("m1") + second[:40]), ("cut",))
    stream(server, ("send", RETRY + second), ("hold", 2))
    with mf.stream(to=TO) as events:
        assert ids([next(events), next(events)]) == ["m1", "m2"]
    assert server.requests[1].headers["last-event-id"] == "m1"


def test_cut_before_the_first_byte_of_a_reconnect(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    stream(server, ("cut",))  # 200, then nothing
    stream(server, ("send", RETRY + event("m2")), ("hold", 2))
    with mf.stream(to=TO) as events:
        assert ids([next(events), next(events)]) == ["m1", "m2"]
    assert clock.sleeps == [3.0, 3.0]
    assert [r.headers.get("last-event-id") for r in server.requests] == [None, "m1", "m1"]


def test_cut_before_the_first_event_reads_the_gap(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("pause", 0.2), ("send", event("m_gap") + event("m_new")), ("hold", 2))
    server.answer(json={"messages": [item_json(id="m_gap2"), item_json(id="m_gap")], "next_cursor": None})
    with mf.stream(to=TO) as events:
        assert ids([next(events), next(events), next(events)]) == ["m_gap", "m_gap2", "m_new"]
    stream_again, listing = server.requests[1], server.requests[2]
    assert "last-event-id" not in stream_again.headers
    assert listing.path == "/v1/messages" and listing.params["to"] == TO and listing.params["limit"] == "100"
    since = datetime.fromisoformat(listing.params["since"])
    assert abs((datetime.now(UTC) - since).total_seconds() - 1) < 5  # the server's Date minus 1 s


GAP = {"received_at": "2026-11-28T14:03:11.123Z"}
LIVE = {"received_at": "2026-11-28T14:03:12.456Z"}


def test_gap_fill_when_the_first_chunk_also_has_a_live_event(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 2))  # "retry:" and an event in ONE write
    server.answer(json={"messages": [item_json(id="m_gap", **GAP)], "next_cursor": None})
    with mf.stream(to=TO, timeout=0.5) as events:
        assert ids([next(events), next(events)]) == ["m_gap", "m_live"]
        with pytest.raises(WaitTimeout):
            next(events)  # nothing twice
    assert [r.path for r in server.requests] == ["/v1/stream", "/v1/stream", "/v1/messages"]


def test_gap_fill_after_the_list_request_failed(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 2))
    for _ in range(3):
        server.answer(cut=True)  # the list request fails (after its own retries); the stream reconnects
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 2))  # m_live replayed
    server.answer(
        json={"messages": [item_json(id="m_live", **LIVE), item_json(id="m_gap", **GAP)], "next_cursor": None}
    )
    with mf.stream(to=TO, timeout=1.2) as events:
        assert ids([next(events), next(events)]) == ["m_gap", "m_live"]
        with pytest.raises(WaitTimeout):
            next(events)
    assert server.requests[5].headers["last-event-id"] == "m_live"
    assert server.requests[6].path == "/v1/messages"


BAD = b"id: m_bad\nevent: message.received\ndata: {}\n\n"


def collect(events: Any, calls: int) -> tuple[list[str], int]:
    """Up to ``calls`` times next(), until WaitTimeout: the ids, and how often an unreadable message was reported."""
    got, errors = [], 0
    for _ in range(calls):
        try:
            got.append(next(events).id)
        except WaitTimeout:
            break
        except MailFetchError as exc:
            assert "Unexpected response" in str(exc)
            errors += 1
    return got, errors


def page(*items: Any, cursor: str | None = None) -> dict[str, Any]:
    return {"messages": list(items), "next_cursor": cursor}


def test_a_bad_event_does_not_lose_the_ones_after_it(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("pause", 0.1), ("send", BAD + event("m1") + event("m2")), ("hold", 2))  # ONE write
    with mf.stream(to=TO, timeout=0.5) as events:
        assert collect(events, 4) == (["m1", "m2"], 1)  # reported once


def test_a_bad_event_in_the_chunk_of_the_first_line(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY + BAD + event("m1")), ("hold", 2))
    with mf.stream(to=TO, timeout=0.3) as events:  # entering does not raise
        assert collect(events, 3) == (["m1"], 1)


def test_a_skipped_bad_event_moves_the_last_id(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY + event("m1") + BAD), ("cut",))
    stream(server, ("send", RETRY + BAD + event("m2")), ("hold", 2))  # replayed anyway: not reported again
    with mf.stream(to=TO, timeout=0.3) as events:
        assert collect(events, 4) == (["m1", "m2"], 1)
    assert server.requests[1].headers["last-event-id"] == "m_bad"


def test_an_event_with_an_id_that_is_not_a_string_is_unreadable(mf: Any, server: FakeAPI) -> None:
    odd = b"id: m_odd\nevent: message.received\ndata: " + json.dumps(item_json(id=["m"])).encode() + b"\n\n"
    stream(server, ("send", RETRY + odd + event("m1")), ("hold", 2))
    with mf.stream(to=TO, timeout=0.3) as events:
        assert collect(events, 3) == (["m1"], 1)


def test_a_bad_message_in_the_gap_list_does_not_block_the_stream(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 5))
    for _ in range(4):
        server.answer(json=page(item_json(id="m_gap"), {"id": "m_bad"}))  # the same list on every read
    with mf.stream(to=TO, timeout=0.5) as events:
        assert collect(events, 4) == (["m_gap", "m_live"], 1)


def test_a_message_bad_in_the_list_and_live_is_reported_once(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + BAD + event("m_live", **LIVE)), ("hold", 5))
    server.answer(json=page({"id": "m_bad"}, item_json(id="m_gap", **GAP), "not an object"))
    with mf.stream(to=TO, timeout=0.3) as events:
        assert collect(events, 4) == (["m_gap", "m_live"], 1)


def test_a_list_that_is_never_readable_does_not_block_the_stream(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 5))
    for _ in range(5):
        server.answer(body=b"<html>not our API</html>")
    with mf.stream(to=TO, timeout=0.3) as events:
        assert collect(events, 4) == (["m_live"], 2)  # each of the two reads is reported, then the stream goes on
    assert [r.path for r in server.requests].count("/v1/messages") == 2


def test_a_list_that_is_always_too_slow_does_not_block_the_live_messages(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 5))
    server.answer(json=page(), delay=2)
    server.answer(json=page(), delay=2)
    server.answer(json=page(item_json(id="m_live", **LIVE), item_json(id="m_gap", **GAP)))
    with mf.stream(to=TO, timeout=0.3) as events:
        with pytest.raises(WaitTimeout):
            next(events)  # the first time: the list may be there with the next call
        assert ids([next(events), next(events)]) == ["m_live", "m_gap"]  # late, but not lost and not twice
        with pytest.raises(WaitTimeout):
            next(events)


def test_live_messages_after_the_first_line_do_not_wait_for_a_slow_list(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("pause", 0.1), ("send", event("m1") + event("m2")), ("hold", 5))
    server.answer(json=page(), delay=2)
    server.answer(json=page(), delay=2)
    server.answer(json=page(item_json(id="m_gap", **GAP)))
    with mf.stream(to=TO, timeout=0.3) as events:
        with pytest.raises(WaitTimeout):
            next(events)
        assert next(events).id == "m1"
        started = time.monotonic()
        assert next(events).id == "m2"  # already here: not one more timeout
        assert time.monotonic() - started < 0.2
        assert next(events).id == "m_gap"
    assert [r.path for r in server.requests].count("/v1/stream") == 2


def test_a_list_that_always_fails_does_not_lose_live_messages(mf: Any, server: FakeAPI) -> None:
    """After three failures the stream reconnects: what the old connection had already received must be kept."""
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("pause", 0.05), ("send", event("m_live")), ("hold", 5))

    def answer(request: Recorded) -> Answer:
        if request.path == "/v1/messages":
            return Answer(status=503, body=b"deploying", delay=0.05)
        return Answer(stream=[("send", RETRY), ("hold", 5)])

    for _ in range(200):
        server.respond_with(answer)
    with mf.stream(to=TO, timeout=1.2) as events:
        with pytest.raises(WaitTimeout):
            next(events)
        assert next(events).id == "m_live"


def test_the_old_reader_thread_has_ended_before_a_reconnect(monkeypatch: pytest.MonkeyPatch, server: FakeAPI) -> None:
    """Sync only. When its read fails, urllib3 closes the connection object in the reader thread. That object may
    already be in the pool again: a thread that ends late would close the connection of the next request."""
    pump = _sync._pump

    def slow_to_end(*args: Any) -> None:
        pump(*args)
        time.sleep(0.05)

    monkeypatch.setattr(_sync, "_pump", slow_to_end)
    readers: list[int] = []

    def count_readers(_request: Recorded) -> None:
        readers.append(sum(thread.name == "mailfetch-stream" for thread in threading.enumerate()))

    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("hold", 2))
    server.answer(status=400, json=error_json("x", True))  # not sent again: the open stream is closed
    stream(server, ("send", RETRY), ("hold", 2), before=count_readers)
    server.answer(json=page(item_json(id="m_gap")))
    mf = make_client("sync", None, TEST_KEY, server.url, FakeClock())
    with mf, mf.stream(to=TO) as events:
        assert next(events).id == "m_gap"
    assert readers == [0]


def test_the_gap_fill_keeps_to_the_timeout(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("hold", 10))
    server.answer(json=page(), delay=1.5)  # a slow list
    server.answer(json=page(item_json(id="m_gap")))
    with mf.stream(to=TO, timeout=0.3) as events:
        started = time.monotonic()
        with pytest.raises(WaitTimeout):
            next(events)
        assert time.monotonic() - started < 1
        assert next(events).id == "m_gap"  # the next call reads the list again
    assert [r.path for r in server.requests].count("/v1/stream") == 2  # the timeout did not cut the connection


def test_a_list_that_arrives_in_small_pieces_keeps_to_the_timeout(mf: Any, server: FakeAPI) -> None:
    """Every byte starts a read timeout again: the limit must hold for the whole answer."""
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 10))
    stream(server, *[("send", b" "), ("pause", 0.1)] * 20, chunked=False)  # 2 s
    server.answer(json=page(item_json(id="m_gap", **GAP)))
    with mf.stream(to=TO, timeout=0.3) as events:
        started = time.monotonic()
        with pytest.raises(WaitTimeout):
            next(events)
        assert time.monotonic() - started < 1
        assert server.disconnected.wait(1)  # the unfinished answer is not left open
        assert ids([next(events), next(events)]) == ["m_gap", "m_live"]  # the waiting message was kept
    assert [r.path for r in server.requests].count("/v1/stream") == 2


def test_a_rate_limited_gap_fill_keeps_to_the_timeout(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m_live", **LIVE)), ("hold", 5))
    server.answer(status=429, json=error_json("rate_limited", True, retry_after=30))
    server.answer(json=page(item_json(id="m_gap", **GAP)))
    with mf.stream(to=TO, timeout=0.5) as events:
        with pytest.raises(WaitTimeout, match="rate_limited") as caught:
            next(events)
        assert isinstance(caught.value.__cause__, RateLimitError)
        assert len(clock.sleeps) == 2 and max(clock.sleeps) <= 0.5  # before the reconnect, and after the 429
        assert ids([next(events), next(events)]) == ["m_gap", "m_live"]
    assert [r.path for r in server.requests] == ["/v1/stream", "/v1/stream", "/v1/messages", "/v1/messages"]


def test_a_rate_limited_gap_fill_waits_for_retry_after(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("hold", 5))
    server.answer(status=429, json=error_json("rate_limited", True, retry_after=2))
    server.answer(json=page(item_json(id="m_gap")))
    with mf.stream(to=TO) as events:
        assert next(events).id == "m_gap"
    assert clock.sleeps == [3.0, 2.0]


def test_a_gap_list_with_several_pages(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY + event("m4", received_at="2026-11-28T14:03:14Z")), ("hold", 5))
    server.answer(json=page(item_json(id="m3", received_at="2026-11-28T14:03:13Z"), {"id": "m_bad"}, cursor="c 2"))
    server.answer(json=page(item_json(id="m2", received_at="2026-11-28T14:03:12Z"), cursor="c3"))
    server.answer(json=page(item_json(id="m1", received_at="2026-11-28T14:03:11Z")))
    with mf.stream(to=TO, timeout=0.5) as events:
        assert collect(events, 6) == (["m1", "m2", "m3", "m4"], 1)
    pages = [r.params for r in server.requests if r.path == "/v1/messages"]
    assert [p.get("cursor") for p in pages] == [None, "c 2", "c3"]
    assert len({p["since"] for p in pages}) == 1 and all(p["to"] == TO for p in pages)


def test_a_slow_page_continues_with_the_next_call(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("hold", 5))
    server.answer(json=page(item_json(id="m2", **LIVE), cursor="c2"))
    server.answer(json=page(), delay=1.5)
    server.answer(json=page(item_json(id="m1", **GAP)))
    with mf.stream(to=TO, timeout=0.4) as events:
        with pytest.raises(WaitTimeout):
            next(events)
        assert ids([next(events), next(events)]) == ["m1", "m2"]
    assert [r.params.get("cursor") for r in server.requests[2:]] == [None, "c2", "c2"]


def test_a_reconnect_during_the_gap_fill_starts_from_the_first_page(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",))
    stream(server, ("send", RETRY), ("hold", 5))
    server.answer(json=page(item_json(id="m2", received_at="2026-11-28T14:03:12Z"), cursor="c2"))
    for _ in range(3):
        server.answer(status=503, body=b"deploying")  # page 2 fails for good: a new connection
    stream(server, ("send", RETRY), ("hold", 5))
    # m3 arrived between the two connections: only a list read from its start has it.
    server.answer(json=page(item_json(id="m3", received_at="2026-11-28T14:03:13Z"), cursor="c2"))
    server.answer(json=page(*[item_json(id=f"m{n}", received_at=f"2026-11-28T14:03:1{n}Z") for n in (2, 1)]))
    with mf.stream(to=TO, timeout=2) as events:
        assert ids([next(events) for _ in range(3)]) == ["m1", "m2", "m3"]


def test_without_date_there_is_no_gap_fill(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("cut",), date=False)
    stream(server, ("send", RETRY + event("m1")), ("hold", 2), date=False)
    with mf.stream(to=TO) as events:
        assert next(events).id == "m1"
    assert [r.path for r in server.requests] == ["/v1/stream", "/v1/stream"]


@pytest.mark.parametrize(("status", "error"), [(401, AuthenticationError), (404, NotFoundError)])
def test_fatal_error_on_a_reconnect(mf: Any, server: FakeAPI, status: int, error: type[Exception]) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    server.answer(status=status, json=error_json("x"))
    with mf.stream(to=TO) as events:
        next(events)
        with pytest.raises(error) as caught:
            next(events)
        assert caught.value.__cause__ is not caught.value  # never its own cause
        with pytest.raises(MailFetchError, match="ended after an error"):
            next(events)
    assert len(server.requests) == 2


def test_rate_limited_first_connection(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    server.answer(status=429, json=error_json("rate_limited", True))
    with pytest.raises(RateLimitError), mf.stream(to=TO):
        pass
    assert len(server.requests) == 1 and clock.sleeps == []


def test_rate_limited_reconnect_is_retried(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    server.answer(status=429, json=error_json("rate_limited", True))
    server.answer(status=429, json=error_json("rate_limited", True))
    stream(server, ("send", RETRY + event("m2")), ("hold", 2))
    with mf.stream(to=TO) as events:
        assert ids([next(events), next(events)]) == ["m1", "m2"]
    assert clock.sleeps == [3.0, 1.0, 2.0]


def test_rate_limited_reconnect_gives_up(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    for _ in range(4):
        server.answer(status=429, json=error_json("rate_limited", True))
    with mf.stream(to=TO) as events:
        next(events)
        with pytest.raises(RateLimitError) as caught:
            next(events)
    assert caught.value.__cause__ is not caught.value
    assert clock.sleeps == [3.0, 1.0, 2.0, 4.0]


def test_a_short_timeout_does_not_use_up_the_rate_limit_attempts(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    for _ in range(3):
        server.answer(status=429, json=error_json("rate_limited", True), delay=0.25)  # longer than the timeout
    stream(server, ("send", RETRY + event("m2")), ("hold", 2))
    with mf.stream(to=TO, timeout=0.2) as events:
        next(events)
        for _ in range(3):
            with pytest.raises(WaitTimeout):
                next(events)
        assert next(events).id == "m2"


def test_reconnecting_gives_up_after_the_limit(monkeypatch: pytest.MonkeyPatch, mf: Any, server: FakeAPI) -> None:
    monkeypatch.setattr(_core, "STREAM_RECONNECT_FOR", 10)
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    for _ in range(4):
        server.answer(status=503, body=b"deploying")
    with mf.stream(to=TO) as events:
        next(events)
        with pytest.raises(MailFetchConnectionError, match="could not reconnect for 10 seconds") as caught:
            next(events)
    assert isinstance(caught.value.__cause__, MailFetchError)
    assert len(server.requests) == 5  # the stream, then 503 at +3, +6, +9 s; at +12 s it gives up


def test_after_a_pause_the_stream_tries_before_it_gives_up(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    server.answer(status=503, body=b"deploying", delay=0.4)  # the only failed attempt, longer than the timeout
    stream(server, ("send", RETRY + event("m2")), ("hold", 2))  # the API is back
    with mf.stream(to=TO, timeout=0.3) as events:
        assert next(events).id == "m1"
        with pytest.raises(WaitTimeout):
            next(events)
        clock.now += 120  # the test does something else for two minutes
        assert next(events).id == "m2"


def test_after_a_pause_one_failed_attempt_is_enough_to_give_up(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    server.answer(status=503, body=b"deploying", delay=0.4)
    server.answer(status=503, body=b"deploying")
    with mf.stream(to=TO, timeout=0.3) as events:
        next(events)
        with pytest.raises(WaitTimeout):
            next(events)
        clock.now += 120
        with pytest.raises(MailFetchConnectionError, match="could not reconnect"):
            next(events)
    assert len(server.requests) == 3


def test_after_a_pause_a_fatal_error_still_ends_the_stream_at_once(mf: Any, server: FakeAPI, clock: FakeClock) -> None:
    stream(server, ("send", RETRY + event("m1")), ("cut",))
    server.answer(status=503, body=b"deploying", delay=0.4)
    server.answer(status=401, json=error_json("unauthorized"))
    with mf.stream(to=TO, timeout=0.3) as events:
        next(events)
        with pytest.raises(WaitTimeout):
            next(events)
        clock.now += 120
        with pytest.raises(AuthenticationError):
            next(events)
        with pytest.raises(MailFetchError, match="ended after an error"):
            next(events)
    assert len(server.requests) == 3


@pytest.mark.parametrize("how", ["leave", "exception", "break", "client close"])
def test_the_server_sees_the_disconnect(mf: Any, server: FakeAPI, how: str) -> None:
    stream(server, ("send", RETRY + event("m1")), ("hold", 2))
    expected = pytest.raises(ZeroDivisionError) if how == "exception" else contextlib.nullcontext()
    with expected, mf.stream(to=TO) as events:
        if how == "exception":
            _ = 1 / 0
        if how == "break":
            for _message in events:
                break
        if how == "client close":
            mf.close()
            assert server.disconnected.wait(1)
            with pytest.raises(MailFetchError, match="the client is closed"):
                next(events)
    assert server.disconnected.wait(1)


def test_wait_inside_the_block(mf: Any, server: FakeAPI) -> None:
    stream(server, ("send", RETRY), ("hold", 2))
    server.answer(json=message_json())
    with mf.stream(to=TO):
        assert mf.wait(TO).code == "482913"  # the stream does not block other calls of the client


def test_misuse_is_a_clear_error(mf: Any, server: FakeAPI) -> None:
    events = mf.stream(to=TO)
    with pytest.raises(MailFetchError, match="in a with block"):
        next(events)
    stream(server, ("send", RETRY), ("hold", 2))
    with events, pytest.raises(MailFetchError, match="entered only once"), events:
        pass
    with pytest.raises(MailFetchError, match="has ended"):
        next(events)
    with pytest.raises(MailFetchError, match="entered only once"), events:
        pass
    assert len(server.requests) == 1


@pytest.mark.parametrize("arguments", [{"to": ""}, {"tag": ""}, {"timeout": 0}, {"timeout": -1}])
def test_bad_arguments(mf: Any, arguments: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        mf.stream(**arguments)
