"""The async client, on aiohttp. It only sends, sleeps and loops: the rules are in _core.

Needs the extra: pip install "mailfetch[async]". Importing this module works without aiohttp.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
import urllib.parse
import urllib.request
import weakref
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from types import TracebackType
from typing import Any, TypeVar

try:
    import aiohttp
    import yarl
except ImportError:  # the sync client works without the extra
    aiohttp = None  # type: ignore[assignment]

from . import _core
from .errors import APIError, MailFetchConnectionError, MailFetchError, WaitTimeout
from .models import Address, Delivery, Me, Message, Webhook, WebhookCreated

T = TypeVar("T")

MISSING_AIOHTTP = 'AsyncMailFetch needs aiohttp: pip install "mailfetch[async]"'
OTHER_LOOP = "AsyncMailFetch was first used in another event loop; create one client per event loop"


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:  # messages.list() may be called outside the loop; the request inside checks again
        return None


def _response(response: aiohttp.ClientResponse, body: bytes) -> _core.Response:
    return _core.Response(response.status, {k.lower(): v for k, v in response.headers.items()}, body)


class AsyncMailFetch:
    """Async client of the MailFetch API, with the same methods as MailFetch.

    >>> async with AsyncMailFetch() as mf:  # api_key argument or the MAILFETCH_KEY environment variable
    ...     to = await mf.new_address("signup")
    ...     msg = await mf.wait(to, timeout=60)
    """

    def __init__(self, api_key: str | None = None, *, base_url: str = _core.DEFAULT_BASE_URL) -> None:
        if aiohttp is None:
            raise ImportError(MISSING_AIOHTTP)
        self._api_key = _core.resolve_api_key(api_key, os.environ.get(_core.KEY_ENV))
        self._base_url = _core.check_base_url(base_url)
        self._session: aiohttp.ClientSession | None = None  # created in the running loop, at the first request
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False
        self._streams: weakref.WeakSet[AsyncStream] = weakref.WeakSet()
        self._me: Me | None = None
        self._me_lock: asyncio.Lock | None = None
        self._sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
        self._clock = time.monotonic
        self.messages = _AsyncMessages(self)
        self.addresses = _AsyncAddresses(self)
        self.webhooks = _AsyncWebhooks(self)

    def __repr__(self) -> str:
        return f"AsyncMailFetch(base_url={self._base_url!r})"

    async def close(self) -> None:
        """Close the connections, also of open streams. Every later call raises MailFetchError; twice is fine."""
        self._closed = True
        for stream in list(self._streams):
            stream._close_now()
        if self._session is not None:
            await self._session.close()

    async def __aenter__(self) -> AsyncMailFetch:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise MailFetchError(_core.CLOSED_MESSAGE)
        loop = _running_loop()
        if self._loop is not None and loop is not None and self._loop is not loop:
            raise MailFetchError(OTHER_LOOP)

    # ------------------------------------------------------------ sending

    def _session_here(self) -> aiohttp.ClientSession:
        self._check_open()
        if self._session is None:
            self._loop = asyncio.get_running_loop()
            # trust_env=False: aiohttp would read ~/.netrc; proxies are chosen per request below.
            self._session = aiohttp.ClientSession(trust_env=False)
            # aiohttp silently resends an idempotent request once after a cut connection; requests does not.
            # Our retries (_core.retry_delay) decide alone, so both clients make the same number of attempts.
            self._session._retry_connection = False
        return self._session

    async def _request(
        self, request: _core.Request, read_timeout: float
    ) -> tuple[aiohttp.ClientResponse | None, MailFetchConnectionError | None, tuple[str, ...]]:
        """Start one HTTP attempt: the response (headers read), or our connection error; and the secrets to mask."""
        session = self._session_here()
        url = _core.build_url(self._base_url, request)
        scheme, host = url.split("://", 1)[0], urllib.parse.urlsplit(url).hostname or ""
        proxy = _core.select_proxy(scheme, urllib.request.getproxies(), bool(urllib.request.proxy_bypass(host)))
        proxy_url, proxy_authorization = _core.split_proxy(proxy) if proxy else (None, None)
        secrets = (self._api_key, *_core.proxy_secrets(proxy))
        headers = {**_core.request_headers(request), "Authorization": _core.authorization(self._api_key)}
        proxy_headers = None
        if proxy_authorization:
            # Like aiohttp's own proxy_auth: on the CONNECT for https, on the request to the proxy for http.
            if scheme == "https":
                proxy_headers = {"Proxy-Authorization": proxy_authorization}
            else:
                headers["Proxy-Authorization"] = proxy_authorization
        try:
            response = await session.request(
                request.method,
                yarl.URL(url, encoded=True),
                data=request.body,
                headers=headers,
                proxy=proxy_url,
                proxy_headers=proxy_headers,
                timeout=aiohttp.ClientTimeout(total=None, sock_connect=_core.CONNECT_TIMEOUT, sock_read=read_timeout),
                allow_redirects=False,
            )
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:  # asyncio.TimeoutError is TimeoutError
            return None, _core.connection_error(request, exc, secrets), secrets
        return response, None, secrets

    async def _send(self, request: _core.Request, read_timeout: float) -> _core.Response:
        """One HTTP attempt. Never raises an exception of aiohttp; never catches CancelledError."""
        response, failure, secrets = await self._request(request, read_timeout)
        if response is not None:
            try:
                return _response(response, await response.read())
            except (aiohttp.ClientError, TimeoutError, OSError) as exc:
                failure = _core.connection_error(request, exc, secrets)
            finally:
                response.release()
        assert failure is not None
        raise failure  # outside the except block: no exception of aiohttp in __context__

    async def _open_stream(self, request: _core.Request) -> tuple[aiohttp.ClientResponse, tuple[str, ...]]:
        """Open GET /v1/stream; return the 200 response (body not read yet), or raise a MailFetchError."""
        response, failure, secrets = await self._request(request, _core.STREAM_READ_TIMEOUT)
        if response is not None and response.status == 200:
            return response, secrets
        if response is not None:
            body = b""
            try:
                body = await response.read()
            except (aiohttp.ClientError, TimeoutError, OSError):
                pass
            finally:
                response.close()
            error = _core.error_from_response(_response(response, body))
            failure = error or MailFetchConnectionError(f"The stream answered {response.status}, not 200.")
        assert failure is not None
        raise failure

    async def _call(self, request: _core.Request) -> _core.Response:
        """Send with retries; return a 2xx response or raise a MailFetchError."""
        attempt = 0
        resent = False
        while True:
            attempt += 1
            try:
                response = await self._send(request, _core.READ_TIMEOUT)
                error: MailFetchError | None = _core.error_from_response(response)
            except MailFetchConnectionError as exc:
                error = exc
            if error is None:
                return response
            if _core.is_done_delete(request, error, resent):
                return response
            delay = _core.retry_delay(request, attempt, error)
            if delay is None:
                raise error
            resent = resent or _core.may_have_succeeded(error)
            await self._sleep(delay)

    async def _paginate(
        self,
        first: _core.Request,
        next_request: Callable[[int, str], _core.Request],
        limit: int | None,
        parse_page: Callable[[Any], tuple[list[T], str | None]],
    ) -> AsyncIterator[T]:
        """Items of all pages, following next_cursor; at most ``limit`` in total."""
        returned = 0
        request = first
        while True:
            items, cursor = _core.parse_body((await self._call(request)).body, parse_page)
            for item in items:
                yield item
                returned += 1
                if limit is not None and returned >= limit:
                    return
            if cursor is None:
                return
            request = next_request(returned, cursor)

    # ------------------------------------------------------------ account

    async def me(self) -> Me:
        """Plan, account code, mail domains, limits and usage. Always asks the API."""
        return _core.parse_body((await self._call(_core.me_request())).body, _core.me_from_json)

    async def domains(self) -> list[str]:
        """The mail domains of the account, sorted by name."""
        return _core.parse_body((await self._call(_core.domains_request())).body, _core.domains_from_json)

    async def new_address(self, tag: str = "test", *, domain: str | None = None) -> str:
        """A new tagged address ``<tag>-<8 random>.<account_code>@<domain>``. Needs no API call to exist.

        ``domain`` defaults to the first domain of the account. The account is read once and cached, also when
        several tasks call this at the same time. Raises ValueError for an invalid tag (before any request) or a
        domain the account does not have.
        """
        _core.check_tag(tag)
        self._check_open()
        if self._me is None:
            if self._me_lock is None:
                self._me_lock = asyncio.Lock()
            async with self._me_lock:
                if self._me is None:
                    self._me = await self.me()
        return _core.make_address(tag, self._me, domain)

    # ------------------------------------------------------------ stream

    def stream(
        self, *, to: str | None = None, tag: str | None = None, timeout: float | None = _core.STREAM_DEFAULT_TIMEOUT
    ) -> AsyncStream:
        """New messages as they arrive, over one open connection. Use it in an async with block::

            async with mf.stream(to=to) as events:   # connected here
                ...                                  # trigger the email
                msg = await anext(events)            # or: async for msg in events

        ``timeout``: the longest wait for the next message, counted from each ``anext()`` (None: no limit);
        then WaitTimeout, and the stream can still be used. While reconnecting it can be exceeded by the time of
        one connection attempt. Messages have no text, html or headers.

        A message that cannot be read raises MailFetchError once, after the messages that came with it (of several, only
        the first is reported); the stream can still be used.
        """
        self._check_open()
        return AsyncStream(self, to, tag, timeout)

    # ------------------------------------------------------------ wait

    async def wait(
        self,
        to: str,
        *,
        after: Message | None = None,
        since: datetime | None = None,
        timeout: float = 30,
        from_: str | None = None,
        subject: str | None = None,
    ) -> Message:
        """Wait for an email to ``to`` and return it in full (the newest, if several match).

        ``timeout`` is the total in seconds and may exceed 60. Without ``after`` and ``since`` the API looks at
        emails from 120 s before each request. For an address used more than once, pass ``after=<previous message>``
        (or an aware ``since``) so the previous email is not returned again.
        Raises WaitTimeout when nothing arrives in time. Cancelling the task ends the wait at once.
        """
        since_text = _core.wait_since(after, since)
        _core.check_wait_timeout(timeout)
        self._check_open()
        deadline = self._clock() + timeout
        last_error: MailFetchError | None = None
        while (seconds := _core.wait_seconds(deadline, self._clock())) is not None:
            request = _core.wait_request(to, since_text, seconds, from_, subject)
            try:
                response = await self._send(request, _core.wait_read_timeout(seconds))
                error: MailFetchError | None = _core.error_from_response(response)
            except MailFetchConnectionError as exc:
                error = exc
            if error is None:
                if response.status == 200:
                    return _core.parse_body(response.body, _core.message_from_json)
                last_error = None  # 204: nothing yet
                continue
            delay = _core.wait_retry_delay(error, deadline, self._clock())
            if delay is None:
                raise error
            last_error = error
            await self._sleep(delay)
        raise _core.wait_timeout_error(to, timeout, last_error) from last_error


class _AsyncMessages:
    def __init__(self, client: AsyncMailFetch) -> None:
        self._client = client

    def list(
        self,
        *,
        to: str | None = None,
        tag: str | None = None,
        domain: str | None = None,
        from_: str | None = None,
        subject: str | None = None,
        since: datetime | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[Message]:
        """Iterate (``async for``) over the matching messages, newest first, across all pages.

        ``limit`` is the maximum number of messages returned in total (None: all), not the page size.
        Listed messages have text, html and headers = None: use ``get()`` for those.
        """
        _core.check_limit(limit)
        self._client._check_open()

        def request(returned: int, cursor: str | None) -> _core.Request:
            size = _core.page_size(limit, returned)
            return _core.list_messages_request(
                to=to, tag=tag, domain=domain, from_=from_, subject=subject, since=since, page_size=size, cursor=cursor
            )

        first = request(0, None)  # validates the arguments now, not at the first iteration
        return self._client._paginate(first, request, limit, _core.message_page_from_json)

    async def get(self, message_id: str, *, headers: bool = False) -> Message:
        """The full message; ``headers=True`` also returns its email headers."""
        response = await self._client._call(_core.get_message_request(message_id, headers))
        return _core.parse_body(response.body, _core.message_from_json)

    async def raw(self, message_id: str) -> bytes:
        """The original email (.eml)."""
        return (await self._client._call(_core.raw_request(message_id))).body

    async def attachment(self, message_id: str, attachment_id: str) -> bytes:
        """One attachment, decoded."""
        return (await self._client._call(_core.attachment_request(message_id, attachment_id))).body

    async def delete(self, message_id: str) -> None:
        await self._client._call(_core.delete_message_request(message_id))

    async def delete_all(self, to: str) -> None:
        """Delete every message sent to the address ``to``."""
        await self._client._call(_core.delete_all_request(to))


class _AsyncAddresses:
    def __init__(self, client: AsyncMailFetch) -> None:
        self._client = client

    async def claim(self, local: str, domain: str) -> Address:
        """Reserve ``local@domain`` (no account code). Claiming one you hold already returns it."""
        response = await self._client._call(_core.claim_request(local, domain))
        return _core.parse_body(response.body, _core.address_from_json)

    async def release(self, address: str) -> None:
        await self._client._call(_core.release_request(address))

    async def list(self) -> list[Address]:
        """Your claimed addresses, newest first."""
        response = await self._client._call(_core.list_addresses_request())
        return _core.parse_body(response.body, _core.addresses_from_json)


class _AsyncWebhooks:
    def __init__(self, client: AsyncMailFetch) -> None:
        self._client = client

    async def create(self, url: str, *, filter_to: str | None = None) -> WebhookCreated:
        """Create a webhook for ``url`` (public https). ``filter_to``: an exact address, or an exact tag.

        The answer has the signing secret, shown only this once. Never resent after a cut connection:
        check ``list()`` before creating it again.
        """
        response = await self._client._call(_core.create_webhook_request(url, filter_to))
        return _core.parse_body(response.body, _core.webhook_created_from_json)

    async def delete(self, webhook_id: str) -> None:
        """Delete the webhook and its deliveries, also the pending ones."""
        await self._client._call(_core.delete_webhook_request(webhook_id))

    async def enable(self, webhook_id: str) -> Webhook:
        """Turn a disabled webhook on again and reset its failure count."""
        response = await self._client._call(_core.enable_webhook_request(webhook_id))
        return _core.parse_body(response.body, _core.webhook_from_json)

    async def test(self, webhook_id: str) -> Delivery:
        """Queue a test event (``"test": true``, one attempt); if one is still pending, return that one."""
        response = await self._client._call(_core.test_webhook_request(webhook_id))
        return _core.parse_body(response.body, _core.delivery_from_json)

    def deliveries(self, webhook_id: str, *, limit: int | None = None) -> AsyncIterator[Delivery]:
        """Iterate (``async for``) over the deliveries of a webhook, newest first, across all pages.

        ``limit`` is the maximum number of deliveries returned in total (None: all), not the page size.
        """
        _core.check_limit(limit)
        self._client._check_open()

        def request(returned: int, cursor: str | None) -> _core.Request:
            return _core.deliveries_request(webhook_id, _core.page_size(limit, returned), cursor)

        first = request(0, None)  # validates the arguments now, not at the first iteration
        return self._client._paginate(first, request, limit, _core.delivery_page_from_json)

    async def retry(self, webhook_id: str, delivery_id: str) -> Delivery:
        """Give a failed delivery one more attempt now. Never resent after a cut connection."""
        response = await self._client._call(_core.retry_delivery_request(webhook_id, delivery_id))
        return _core.parse_body(response.body, _core.delivery_from_json)

    async def list(self) -> list[Webhook]:
        """Your webhooks, newest first."""
        response = await self._client._call(_core.list_webhooks_request())
        return _core.parse_body(response.body, _core.webhooks_from_json)


class AsyncStream:
    """New messages from GET /v1/stream; see ``AsyncMailFetch.stream()``. An async iterator: ``anext(events)``
    and ``async for``.

    Reconnects after a cut with Last-Event-ID; before the first event it reads the messages it may have missed
    (since the server's Date of the first connection; skipped when the server sent no Date). Duplicates are dropped.
    """

    def __init__(self, client: AsyncMailFetch, to: str | None, tag: str | None, timeout: float | None) -> None:
        _core.check_stream_args(to, tag, timeout)
        self._client = client
        self._timeout = timeout
        self._state = _core.StreamState(to, tag)
        self._phase = "new"  # new -> open -> closed; a fatal error is kept in self._failure
        self._failure: MailFetchError | None = None
        self._response: aiohttp.ClientResponse | None = None
        self._request = self._state.request()
        self._secrets: tuple[str, ...] = ()
        self._parser = _core.SSEParser()
        self._pending: deque[Message] = deque()
        self._cut: MailFetchError | None = None  # why the connection was lost; a reconnect is due

    def __repr__(self) -> str:
        return f"AsyncStream(to={self._state.to!r}, tag={self._state.tag!r}, {self._phase})"

    async def __aenter__(self) -> AsyncStream:
        if self._phase != "new":
            raise MailFetchError(_core.STREAM_ENTERED_TWICE)
        self._client._check_open()
        self._phase = "open"
        self._client._streams.add(self)
        try:
            await self._connect()  # the first connection: any error is raised at once
        except BaseException:
            await self.close()
            raise
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the connection and free the stream slot. Leaving the async with block does this."""
        self._close_now()

    def _close_now(self) -> None:
        if self._phase in ("new", "open"):
            self._phase = "closed"
        self._disconnect()
        self._client._streams.discard(self)

    def __aiter__(self) -> AsyncStream:
        return self

    async def __anext__(self) -> Message:
        self._check_usable()
        deadline = None if self._timeout is None else time.monotonic() + self._timeout
        self._state.tried = False
        # Messages wait while a gap fill is due: they are returned in order once the list was read.
        while not self._pending or self._state.holds_messages():
            if (error := self._state.take_error()) is not None:
                raise error  # an unreadable message, reported once; the stream goes on
            try:
                if self._response is None:
                    await self._reconnect(deadline)
                elif self._state.needs_gap_fill():
                    await self._fill_gap_or_cut(deadline)
                else:
                    await self._read(deadline)
            except WaitTimeout:
                self._state.out_of_time()
                if self._state.needs_gap_fill() and not self._state.holds_messages():
                    await self._read_arrived()  # nothing was read from the stream while the list was due
                    if self._pending:
                        break
                raise
        return self._pending.popleft()

    # ------------------------------------------------------------ inside

    def _check_usable(self) -> None:
        if self._phase == "new":
            raise MailFetchError(_core.STREAM_OUTSIDE_WITH)
        if self._client._closed:
            raise MailFetchError(_core.CLOSED_MESSAGE)
        if self._phase == "closed":
            raise MailFetchError(_core.STREAM_ENDED)
        if self._failure is not None:
            raise MailFetchError(f"the stream ended after an error: {self._failure}")

    async def _connect(self) -> None:
        """Open a connection and wait for its first line; raise if that fails."""
        self._request = self._state.request()
        self._response, self._secrets = await self._client._open_stream(self._request)
        self._parser = _core.SSEParser()
        try:
            end = time.monotonic() + _core.STREAM_OPEN_TIMEOUT
            while not self._parser.has_line:
                left = end - time.monotonic()
                if left <= 0 or not await self._take(left):
                    raise MailFetchConnectionError(_core.STREAM_NO_FIRST_FRAME)
        except BaseException:  # also a cancelled task or Ctrl-C: never go on with a connection that is half open
            self._disconnect()
            raise
        self._state.on_open(self._response.headers.get("Date"))

    async def _take(self, timeout: float | None) -> bool:
        """Handle the next chunk; False if none came within ``timeout``. A lost connection raises."""
        assert self._response is not None
        failure: BaseException | None = None
        try:
            async with asyncio.timeout(timeout) as limit:
                chunk = await self._response.content.readany()
        except TimeoutError as exc:
            if limit.expired():
                return False  # our limit; aiohttp's own read timeout (40 s) is a lost connection below
            failure = exc
        except (aiohttp.ClientError, OSError) as exc:
            failure = exc
        if failure is None and chunk:
            for event in self._parser.feed(chunk):
                message = self._state.handle(event)
                if message is not None:
                    self._pending.append(message)
            if self._parser.retry is not None:
                self._state.retry = self._parser.retry
            return True
        self._disconnect()
        if failure is None:
            raise MailFetchConnectionError(f"{self._request.method} {self._request.path}: the server closed the stream")
        raise _core.connection_error(self._request, failure, self._secrets)

    async def _read(self, deadline: float | None) -> None:
        left = None if deadline is None else deadline - time.monotonic()
        try:
            if (left is not None and left <= 0) or not await self._take(left):
                raise self._state.timeout_error(self._timeout or 0, None)
        except MailFetchConnectionError as exc:
            self._cut = exc  # reconnect at the next turn of the loop

    async def _read_arrived(self) -> None:
        """Take in what the open connection has already received, without waiting."""
        try:
            while self._response is not None and await self._take(0):
                pass
        except MailFetchConnectionError as exc:
            self._cut = exc  # reconnect with the next call

    async def _reconnect(self, deadline: float | None) -> None:
        assert self._cut is not None
        delay = self._state.reconnect_delay(self._cut, self._client._clock())
        if delay is None:
            self._failure = self._state.gave_up(self._cut)
            raise self._failure from self._state.final_cause(self._failure, self._cut)
        if deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                raise self._state.timeout_error(self._timeout or 0, self._cut) from self._cut
            delay = min(delay, left)
        await self._client._sleep(delay)
        self._state.begin_reconnect()
        try:
            await self._connect()
        except (APIError, MailFetchConnectionError) as exc:
            self._disconnect()
            self._cut = exc

    async def _fill_gap_or_cut(self, deadline: float | None) -> None:
        try:
            await self._fill_gap(deadline)
        except (APIError, MailFetchConnectionError) as exc:  # read the list again after the next reconnect
            await self._read_arrived()  # or live messages that are already here would be lost with the connection
            self._disconnect()
            self._cut = exc

    async def _fill_gap(self, deadline: float | None) -> None:
        """Connected again before any event: the messages since the first connection, page by page.

        Every attempt and every pause ends with the deadline. Then WaitTimeout: the connection, the waiting messages
        and the pages read so far stay, and the next call goes on.
        """
        attempt = 0
        error: MailFetchError | None = None
        while True:
            left = None if deadline is None else deadline - time.monotonic()
            if left is not None and left <= 0:
                raise self._state.timeout_error(self._timeout or 0, error) from error
            request = self._state.gap_request(self._state.gap_cursor)
            attempt += 1
            try:
                response = await self._send_before(request, left)
                error = _core.error_from_response(response)
            except MailFetchConnectionError as exc:
                error = exc
            if error is None:
                if self._state.gap_page(response.body):
                    break
                attempt = 0
                continue
            left = None if deadline is None else deadline - time.monotonic()
            delay = self._state.gap_delay(request, attempt, error, left)
            if delay is None:
                raise error
            await self._client._sleep(delay)
            if left is not None and delay >= left:
                raise self._state.timeout_error(self._timeout or 0, error) from error
        self._pending = deque(self._state.gap_messages(self._pending))

    async def _send_before(self, request: _core.Request, limit: float | None) -> _core.Response:
        """One HTTP attempt that ends after ``limit`` seconds."""
        try:
            async with asyncio.timeout(limit):
                return await self._client._send(request, _core.READ_TIMEOUT)
        except TimeoutError:  # only ours: _send converts the ones of aiohttp
            pass
        raise MailFetchConnectionError(_core.no_answer_in_time(request))

    def _disconnect(self) -> None:
        """Close the connection for real, so the server sees it at once (also when the task was cancelled)."""
        response, self._response = self._response, None
        if response is not None:
            with contextlib.suppress(Exception):
                response.close()
