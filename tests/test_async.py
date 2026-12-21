"""What only the async client has: the session's event loop, concurrency, cancellation, the optional extra."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import time

import pytest
from conftest import TEST_KEY, item_json, me_json
from fake_api import FakeAPI

from mailfetch import AsyncMailFetch, MailFetchError


def test_init_outside_a_loop_and_close_without_request() -> None:
    mf = AsyncMailFetch(TEST_KEY)
    assert mf._session is None
    asyncio.run(mf.close())
    asyncio.run(mf.close())


def test_session_is_created_in_the_running_loop(server: FakeAPI) -> None:
    server.answer(json={"domains": []})

    async def main() -> None:
        async with AsyncMailFetch(TEST_KEY, base_url=server.url) as mf:
            await mf.domains()
            assert mf._loop is asyncio.get_running_loop()

    asyncio.run(main())


def test_second_event_loop_is_a_clear_error(server: FakeAPI) -> None:
    server.answer(json={"domains": []})
    mf = AsyncMailFetch(TEST_KEY, base_url=server.url)
    with asyncio.Runner() as first:
        first.run(mf.domains())
        with pytest.raises(MailFetchError, match="another event loop"):
            asyncio.run(mf.domains())
        first.run(mf.close())
    assert len(server.requests) == 1


def test_new_address_from_several_tasks_requests_me_once(server: FakeAPI) -> None:
    server.answer(json=me_json(), delay=0.05)

    async def main() -> list[str]:
        async with AsyncMailFetch(TEST_KEY, base_url=server.url) as mf:
            return await asyncio.gather(*(mf.new_address("signup") for _ in range(5)))

    addresses = asyncio.run(main())
    assert len(set(addresses)) == 5
    assert [r.path for r in server.requests] == ["/v1/me"]


def test_failed_me_is_not_cached(server: FakeAPI) -> None:
    server.answer(status=401, json={"error": {"code": "unauthorized", "message": "m", "retryable": False}})
    server.answer(json=me_json())

    async def main() -> str:
        async with AsyncMailFetch(TEST_KEY, base_url=server.url) as mf:
            with pytest.raises(MailFetchError):
                await mf.new_address()
            return await mf.new_address()

    assert asyncio.run(main()).endswith(".kd34@pluh.app")


def test_cancelling_wait_closes_the_connection(server: FakeAPI) -> None:
    server.answer(status=204, delay=5)  # the API holds the wait open

    async def main() -> float:
        async with AsyncMailFetch(TEST_KEY, base_url=server.url) as mf:
            task = asyncio.create_task(mf.wait("signup-x7k2m9qa.kd34@pluh.app", timeout=60))
            await asyncio.sleep(0.1)
            started = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):  # not turned into MailFetchError or WaitTimeout
                await task
            return time.monotonic() - started

    assert asyncio.run(main()) < 0.5
    assert server.disconnected.wait(1), "the server still has an open connection"
    assert len(server.requests) == 1


def test_import_without_aiohttp() -> None:
    code = """
import sys
sys.modules["aiohttp"] = None  # as if the extra were not installed
import mailfetch
mailfetch.MailFetch("k")
try:
    mailfetch.AsyncMailFetch("k")
except ImportError as exc:
    print(exc)
"""
    result = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == 'AsyncMailFetch needs aiohttp: pip install "mailfetch[async]"'


def test_cancelling_inside_async_for_closes_the_stream(server: FakeAPI) -> None:
    server.answer(stream=[("send", b"retry: 3000\n\n"), ("hold", 5)])

    async def consume(mf: AsyncMailFetch) -> None:
        async with mf.stream(to="signup-x7k2m9qa.kd34@pluh.app", timeout=None) as events:
            async for _message in events:
                pass

    async def main() -> float:
        async with AsyncMailFetch(TEST_KEY, base_url=server.url) as mf:
            task = asyncio.create_task(consume(mf))
            await asyncio.sleep(0.1)
            started = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not mf._streams
            return time.monotonic() - started

    assert asyncio.run(main()) < 0.5
    assert server.disconnected.wait(1), "the server still has an open stream"


@pytest.mark.parametrize("where", ["before the first line", "while the list is read"])
def test_cancelling_a_reconnect_does_not_lose_messages(server: FakeAPI, where: str) -> None:
    """After asyncio.wait_for(anext(events)) was cancelled, the next anext() goes on correctly."""
    hold, first_line = ("hold", 5), ("send", b"retry: 3000\n\n")
    server.answer(stream=[first_line, ("cut",)])
    if where == "before the first line":
        server.answer(stream=[("pause", 2), first_line, hold])  # half open: must not be used later
        server.answer(stream=[first_line, hold])
    else:
        server.answer(stream=[first_line, hold])
        server.answer(json={"messages": [], "next_cursor": None}, delay=2)
    server.answer(json={"messages": [item_json(id="m_gap")], "next_cursor": None})

    async def no_sleep(_seconds: float) -> None:
        pass

    async def main() -> str:
        async with AsyncMailFetch(TEST_KEY, base_url=server.url) as mf:
            mf._sleep = no_sleep
            async with mf.stream(to="signup-x7k2m9qa.kd34@pluh.app", timeout=3) as events:
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(anext(events), 0.3)
                return (await anext(events)).id

    assert asyncio.run(main()) == "m_gap"
    streams = [r.path for r in server.requests].count("/v1/stream")
    assert streams == (3 if where == "before the first line" else 2)
