"""MailFetch and AsyncMailFetch have the same public methods, parameters and defaults."""

from __future__ import annotations

import inspect

import pytest

from mailfetch import AsyncMailFetch, MailFetch
from mailfetch._async import _AsyncAddresses, _AsyncMessages, _AsyncWebhooks
from mailfetch._sync import _Addresses, _Messages, _Webhooks

PAIRS = [
    (MailFetch, AsyncMailFetch),
    (_Messages, _AsyncMessages),
    (_Addresses, _AsyncAddresses),
    (_Webhooks, _AsyncWebhooks),
]
CONTEXT = {"__enter__": "__aenter__", "__exit__": "__aexit__"}


def public_methods(cls: type) -> set[str]:
    return {name for name, value in vars(cls).items() if callable(value) and not name.startswith("_")}


def parameters(function: object) -> list[tuple[str, object, object, object]]:
    return [(p.name, p.kind, p.default, p.annotation) for p in inspect.signature(function).parameters.values()]


@pytest.mark.parametrize(("sync", "async_"), PAIRS)
def test_same_public_methods(sync: type, async_: type) -> None:
    assert public_methods(sync) == public_methods(async_)


@pytest.mark.parametrize(("sync", "async_"), PAIRS)
def test_same_parameters_and_defaults(sync: type, async_: type) -> None:
    names = public_methods(sync) | ({"__init__"} if sync is MailFetch else set())  # helpers take their client
    for name in names:
        assert parameters(getattr(sync, name)) == parameters(getattr(async_, name)), name


@pytest.mark.parametrize(("sync", "async_"), PAIRS)
def test_return_types_and_coroutines(sync: type, async_: type) -> None:
    for name in public_methods(sync):
        sync_method, async_method = getattr(sync, name), getattr(async_, name)
        sync_return = inspect.signature(sync_method).return_annotation
        async_return = inspect.signature(async_method).return_annotation
        if name == "stream":  # with mf.stream() / async with mf.stream(): a plain function in both
            assert not inspect.iscoroutinefunction(async_method)
            assert (sync_return, async_return) == ("Stream", "AsyncStream")
        elif sync_return.startswith("Iterator["):  # messages.list, webhooks.deliveries: async for x in ...
            assert not inspect.iscoroutinefunction(async_method), name
            assert async_return == "Async" + sync_return, name
        else:
            assert inspect.iscoroutinefunction(async_method), name
            assert sync_return == async_return, name


def test_context_managers() -> None:
    for sync_name, async_name in CONTEXT.items():
        assert hasattr(MailFetch, sync_name) and inspect.iscoroutinefunction(getattr(AsyncMailFetch, async_name))
    assert public_methods(MailFetch) >= {"close"}


def test_streams() -> None:
    from mailfetch._async import AsyncStream
    from mailfetch._sync import Stream

    pairs = {"__enter__": "__aenter__", "__exit__": "__aexit__", "__iter__": "__aiter__", "__next__": "__anext__"}
    for sync_name, async_name in pairs.items():
        assert hasattr(Stream, sync_name) and hasattr(AsyncStream, async_name)
    assert inspect.iscoroutinefunction(AsyncStream.close) and not inspect.iscoroutinefunction(Stream.close)
    assert parameters(Stream.__init__)[2:] == parameters(AsyncStream.__init__)[2:]  # [1] is the client
