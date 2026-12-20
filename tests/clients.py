"""One test suite for both clients: SyncView makes an AsyncMailFetch look like MailFetch."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable, Iterator
from typing import Any

from mailfetch import AsyncMailFetch, MailFetch


class SyncView:
    """Runs every coroutine of the wrapped object on one asyncio.Runner (one loop per test, like a real program)."""

    def __init__(self, target: Any, runner: asyncio.Runner) -> None:
        self._target = target
        self._runner = runner

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._target, name)
        if name in ("messages", "addresses", "webhooks"):
            return SyncView(value, self._runner)
        if not callable(value):
            return value

        def call(*args: Any, **kwargs: Any) -> Any:
            result = value(*args, **kwargs)
            if inspect.iscoroutine(result):
                return self._runner.run(result)
            if hasattr(result, "__aenter__"):
                return StreamView(result, self._runner)
            if hasattr(result, "__anext__"):
                return self._iterate(result)
            return result

        return call

    def _iterate(self, iterator: Any) -> Iterator[Any]:
        async def next_item() -> Any:
            return await iterator.__anext__()

        while True:
            try:
                yield self._runner.run(next_item())
            except StopAsyncIteration:
                return

    def __repr__(self) -> str:
        return repr(self._target)

    def __enter__(self) -> SyncView:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class StreamView:
    """An AsyncStream used like a Stream: with, next() and for, on the same runner."""

    def __init__(self, stream: Any, runner: asyncio.Runner) -> None:
        self._stream = stream
        self._runner = runner

    def __enter__(self) -> StreamView:
        self._runner.run(self._stream.__aenter__())
        return self

    def __exit__(self, *exc: object) -> None:
        self._runner.run(self._stream.__aexit__(*exc))

    def __iter__(self) -> StreamView:
        return self

    def __next__(self) -> Any:
        async def next_item() -> Any:
            return await anext(self._stream)

        return self._runner.run(next_item())

    def close(self) -> None:
        self._runner.run(self._stream.close())


def make_client(
    kind: str, runner: asyncio.Runner | None, api_key: str | None, base_url: str, clock: Any = None
) -> MailFetch | SyncView:
    """A MailFetch, or an AsyncMailFetch behind SyncView; with ``clock``, time and sleep are fake."""
    client: Any = (
        MailFetch(api_key, base_url=base_url) if kind == "sync" else AsyncMailFetch(api_key, base_url=base_url)
    )
    if clock is not None:
        client._clock = clock
        client._sleep = clock.sleep if kind == "sync" else _async_sleep(clock.sleep)
    if kind == "sync":
        return client
    assert runner is not None
    return SyncView(client, runner)


def _async_sleep(sleep: Callable[[float], None]) -> Callable[[float], Any]:
    async def fake(seconds: float) -> None:
        sleep(seconds)

    return fake
