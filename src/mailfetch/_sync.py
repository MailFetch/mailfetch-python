"""The sync client, on requests. It only sends, sleeps and loops: the rules are in _core."""

from __future__ import annotations

import contextlib
import os
import queue
import socket
import threading
import time
import urllib.parse
import urllib.request
import weakref
from collections import deque
from collections.abc import Callable, Iterator
from datetime import datetime
from types import TracebackType
from typing import Any, TypeVar

import requests
import urllib3

from . import _core
from .errors import APIError, MailFetchConnectionError, MailFetchError, WaitTimeout
from .models import Address, Delivery, Me, Message, Webhook, WebhookCreated

T = TypeVar("T")


def _response(response: requests.Response, body: bytes) -> _core.Response:
    return _core.Response(response.status_code, {k.lower(): v for k, v in response.headers.items()}, body)


class _BearerAuth(requests.auth.AuthBase):
    """Passed as ``auth=`` so requests never reads ~/.netrc, which would replace our Authorization header."""

    def __init__(self, api_key: str) -> None:
        self._header = _core.authorization(api_key)

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        request.headers["Authorization"] = self._header
        return request

    def __repr__(self) -> str:
        return "_BearerAuth(***)"


class MailFetch:
    """Client of the MailFetch API.

    >>> with MailFetch() as mf:  # api_key argument or the MAILFETCH_KEY environment variable
    ...     to = mf.new_address("signup")
    ...     msg = mf.wait(to, timeout=60)
    """

    def __init__(self, api_key: str | None = None, *, base_url: str = _core.DEFAULT_BASE_URL) -> None:
        self._api_key = _core.resolve_api_key(api_key, os.environ.get(_core.KEY_ENV))
        self._base_url = _core.check_base_url(base_url)
        self._auth = _BearerAuth(self._api_key)
        self._session = requests.Session()
        self._closed = False
        self._streams: weakref.WeakSet[Stream] = weakref.WeakSet()
        self._me: Me | None = None
        self._sleep = time.sleep
        self._clock = time.monotonic
        self.messages = _Messages(self)
        self.addresses = _Addresses(self)
        self.webhooks = _Webhooks(self)

    def __repr__(self) -> str:
        return f"MailFetch(base_url={self._base_url!r})"

    def close(self) -> None:
        """Close the connections, also of open streams. Every later call raises MailFetchError; twice is fine."""
        self._closed = True
        for stream in list(self._streams):
            stream.close()
        self._session.close()

    def _check_open(self) -> None:
        if self._closed:
            raise MailFetchError(_core.CLOSED_MESSAGE)

    def __enter__(self) -> MailFetch:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    # ------------------------------------------------------------ sending

    def _request(
        self, request: _core.Request, read_timeout: float, stream: bool, limit: float | None = None
    ) -> tuple[requests.Response | None, MailFetchConnectionError | None, tuple[str, ...]]:
        """Start one HTTP attempt: the response, or our connection error; and the secrets to mask later."""
        self._check_open()
        url = _core.build_url(self._base_url, request)
        scheme, host = url.split("://", 1)[0], urllib.parse.urlsplit(url).hostname or ""
        proxy = _core.select_proxy(scheme, urllib.request.getproxies(), bool(urllib.request.proxy_bypass(host)))
        # Explicit keys: requests then adds nothing from the environment (None means: no proxy).
        proxies = {"http": None, "https": None, "all": None, scheme: proxy}
        secrets = (self._api_key, *_core.proxy_secrets(proxy))
        # total: the time to connect counts too, or connecting and then waiting could take twice the limit
        timeout = urllib3.Timeout(connect=_core.CONNECT_TIMEOUT, read=read_timeout, total=limit)
        try:
            response = self._session.request(
                request.method,
                url,
                data=request.body,
                headers=_core.request_headers(request),
                auth=self._auth,
                proxies=proxies,
                timeout=timeout,
                allow_redirects=False,
                stream=stream,
            )
        except (requests.RequestException, urllib3.exceptions.HTTPError, OSError) as exc:
            return None, _core.connection_error(request, exc, secrets), secrets
        return response, None, secrets

    def _send(self, request: _core.Request, read_timeout: float, limit: float | None = None) -> _core.Response:
        """One HTTP attempt, ended after ``limit`` seconds if given. Never raises an exception of requests."""
        end = None if limit is None else time.monotonic() + limit
        response, failure, secrets = self._request(request, read_timeout, stream=limit is not None, limit=limit)
        if response is not None:
            try:
                return _response(response, response.content if end is None else _read_until(response, request, end))
            except (requests.RequestException, urllib3.exceptions.HTTPError, OSError) as exc:
                failure = _core.connection_error(request, exc, secrets)
            except MailFetchConnectionError as exc:
                failure = exc
        assert failure is not None
        raise failure  # outside the except block: no exception of requests in __context__

    def _open_stream(self, request: _core.Request) -> tuple[requests.Response, tuple[str, ...]]:
        """Open GET /v1/stream; return the 200 response (not read yet), or raise a MailFetchError."""
        response, failure, secrets = self._request(request, _core.STREAM_READ_TIMEOUT, stream=True)
        if response is not None and response.status_code == 200:
            return response, secrets
        if response is not None:
            body = b""
            with contextlib.suppress(requests.RequestException, urllib3.exceptions.HTTPError, OSError):
                body = response.content
            response.close()
            error = _core.error_from_response(_response(response, body))
            failure = error or MailFetchConnectionError(f"The stream answered {response.status_code}, not 200.")
        assert failure is not None
        raise failure

    def _call(self, request: _core.Request) -> _core.Response:
        """Send with retries; return a 2xx response or raise a MailFetchError."""
        attempt = 0
        resent = False
        while True:
            attempt += 1
            try:
                response = self._send(request, _core.READ_TIMEOUT)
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
            self._sleep(delay)

    def _paginate(
        self,
        first: _core.Request,
        next_request: Callable[[int, str], _core.Request],
        limit: int | None,
        parse_page: Callable[[Any], tuple[list[T], str | None]],
    ) -> Iterator[T]:
        """Items of all pages, following next_cursor; at most ``limit`` in total."""
        returned = 0
        request = first
        while True:
            items, cursor = _core.parse_body(self._call(request).body, parse_page)
            for item in items:
                yield item
                returned += 1
                if limit is not None and returned >= limit:
                    return
            if cursor is None:
                return
            request = next_request(returned, cursor)

    # ------------------------------------------------------------ account

    def me(self) -> Me:
        """Plan, account code, mail domains, limits and usage. Always asks the API."""
        return _core.parse_body(self._call(_core.me_request()).body, _core.me_from_json)

    def domains(self) -> list[str]:
        """The mail domains of the account, sorted by name."""
        return _core.parse_body(self._call(_core.domains_request()).body, _core.domains_from_json)

    def new_address(self, tag: str = "test", *, domain: str | None = None) -> str:
        """A new tagged address ``<tag>-<8 random>.<account_code>@<domain>``. Needs no API call to exist.

        ``domain`` defaults to the first domain of the account. The account is read once and cached.
        Raises ValueError for an invalid tag (before any request) or a domain the account does not have.
        """
        _core.check_tag(tag)
        self._check_open()
        if self._me is None:
            self._me = self.me()
        return _core.make_address(tag, self._me, domain)

    # ------------------------------------------------------------ stream

    def stream(
        self, *, to: str | None = None, tag: str | None = None, timeout: float | None = _core.STREAM_DEFAULT_TIMEOUT
    ) -> Stream:
        """New messages as they arrive, over one open connection. Use it in a with block::

            with mf.stream(to=to) as events:   # connected here
                ...                            # trigger the email
                msg = next(events)             # or: for msg in events

        ``timeout``: the longest wait for the next message, counted from each ``next()`` (None: no limit);
        then WaitTimeout, and the stream can still be used. While reconnecting it can be exceeded by the time of
        one connection attempt. Messages have no text, html or headers.

        A message that cannot be read raises MailFetchError once, after the messages that came with it (of several, only
        the first is reported); the stream can still be used.
        """
        self._check_open()
        return Stream(self, to, tag, timeout)

    # ------------------------------------------------------------ wait

    def wait(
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
        Raises WaitTimeout when nothing arrives in time.
        """
        since_text = _core.wait_since(after, since)
        _core.check_wait_timeout(timeout)
        self._check_open()
        deadline = self._clock() + timeout
        last_error: MailFetchError | None = None
        while (seconds := _core.wait_seconds(deadline, self._clock())) is not None:
            request = _core.wait_request(to, since_text, seconds, from_, subject)
            try:
                response = self._send(request, _core.wait_read_timeout(seconds))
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
            self._sleep(delay)
        raise _core.wait_timeout_error(to, timeout, last_error) from last_error


class _Messages:
    def __init__(self, client: MailFetch) -> None:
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
    ) -> Iterator[Message]:
        """Iterate over the matching messages, newest first, across all pages.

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

        first = request(0, None)  # validates the arguments now, not at the first next()
        return self._client._paginate(first, request, limit, _core.message_page_from_json)

    def get(self, message_id: str, *, headers: bool = False) -> Message:
        """The full message; ``headers=True`` also returns its email headers."""
        response = self._client._call(_core.get_message_request(message_id, headers))
        return _core.parse_body(response.body, _core.message_from_json)

    def raw(self, message_id: str) -> bytes:
        """The original email (.eml)."""
        return self._client._call(_core.raw_request(message_id)).body

    def attachment(self, message_id: str, attachment_id: str) -> bytes:
        """One attachment, decoded."""
        return self._client._call(_core.attachment_request(message_id, attachment_id)).body

    def delete(self, message_id: str) -> None:
        self._client._call(_core.delete_message_request(message_id))

    def delete_all(self, to: str) -> None:
        """Delete every message sent to the address ``to``."""
        self._client._call(_core.delete_all_request(to))


class _Addresses:
    def __init__(self, client: MailFetch) -> None:
        self._client = client

    def claim(self, local: str, domain: str) -> Address:
        """Reserve ``local@domain`` (no account code). Claiming one you hold already returns it."""
        response = self._client._call(_core.claim_request(local, domain))
        return _core.parse_body(response.body, _core.address_from_json)

    def release(self, address: str) -> None:
        self._client._call(_core.release_request(address))

    def list(self) -> list[Address]:
        """Your claimed addresses, newest first."""
        return _core.parse_body(self._client._call(_core.list_addresses_request()).body, _core.addresses_from_json)


class _Webhooks:
    def __init__(self, client: MailFetch) -> None:
        self._client = client

    def create(self, url: str, *, filter_to: str | None = None) -> WebhookCreated:
        """Create a webhook for ``url`` (public https). ``filter_to``: an exact address, or an exact tag.

        The answer has the signing secret, shown only this once. Never resent after a cut connection:
        check ``list()`` before creating it again.
        """
        response = self._client._call(_core.create_webhook_request(url, filter_to))
        return _core.parse_body(response.body, _core.webhook_created_from_json)

    def delete(self, webhook_id: str) -> None:
        """Delete the webhook and its deliveries, also the pending ones."""
        self._client._call(_core.delete_webhook_request(webhook_id))

    def enable(self, webhook_id: str) -> Webhook:
        """Turn a disabled webhook on again and reset its failure count."""
        response = self._client._call(_core.enable_webhook_request(webhook_id))
        return _core.parse_body(response.body, _core.webhook_from_json)

    def test(self, webhook_id: str) -> Delivery:
        """Queue a test event (``"test": true``, one attempt); if one is still pending, return that one."""
        response = self._client._call(_core.test_webhook_request(webhook_id))
        return _core.parse_body(response.body, _core.delivery_from_json)

    def deliveries(self, webhook_id: str, *, limit: int | None = None) -> Iterator[Delivery]:
        """Iterate over the deliveries of a webhook, newest first, across all pages.

        ``limit`` is the maximum number of deliveries returned in total (None: all), not the page size.
        """
        _core.check_limit(limit)
        self._client._check_open()

        def request(returned: int, cursor: str | None) -> _core.Request:
            return _core.deliveries_request(webhook_id, _core.page_size(limit, returned), cursor)

        first = request(0, None)  # validates the arguments now, not at the first next()
        return self._client._paginate(first, request, limit, _core.delivery_page_from_json)

    def retry(self, webhook_id: str, delivery_id: str) -> Delivery:
        """Give a failed delivery one more attempt now. Never resent after a cut connection."""
        response = self._client._call(_core.retry_delivery_request(webhook_id, delivery_id))
        return _core.parse_body(response.body, _core.delivery_from_json)

    def list(self) -> list[Webhook]:
        """Your webhooks, newest first."""
        return _core.parse_body(self._client._call(_core.list_webhooks_request()).body, _core.webhooks_from_json)


_DATA, _END, _FAILED = "data", "end", "failed"
_READER_END_TIMEOUT = 5.0  # seconds; after the shutdown the reading thread ends at once


def _duplicate(response: requests.Response) -> socket.socket | None:
    """A duplicate of the socket of a response, or None if it is already closed. It works also when http.client
    already detached the socket from its connection (a response without chunks).
    socket.dup() works for sockets on every platform (os.dup does not on Windows)."""
    try:
        fileno = socket.dup(response.raw.fileno())
    except (OSError, ValueError, AttributeError):
        return None
    try:
        return socket.socket(fileno=fileno)
    except OSError:
        socket.close(fileno)  # never leave the duplicate open
        return None


def _shutdown(duplicate: socket.socket | None) -> None:
    """Shut the connection down through a duplicate of its socket: this wakes a thread that reads from it."""
    if duplicate is not None:
        with contextlib.suppress(OSError):
            duplicate.shutdown(socket.SHUT_RDWR)


def _read_until(response: requests.Response, request: _core.Request, end: float) -> bytes:
    """The whole body, or MailFetchConnectionError at ``end``. A read timeout is not enough: it starts again with
    every byte. So a timer shuts the socket down, through a duplicate made before the body was read: at the end of
    the body the connection goes back to the pool, and its descriptor may belong to something else."""
    duplicate = _duplicate(response)
    timer = threading.Timer(max(0.0, end - time.monotonic()), _shutdown, (duplicate,))
    timer.daemon = True
    try:
        timer.start()
        body = response.content
    finally:
        timer.cancel()
        if timer.ident is not None:  # started
            timer.join()  # it only calls shutdown(): never blocks
        if duplicate is not None:
            duplicate.close()
        response.close()
    if time.monotonic() >= end:  # a body without a length ends "normally" after the shutdown: it may be cut off
        raise MailFetchConnectionError(_core.no_answer_in_time(request))
    return body


def _pump(response: requests.Response, chunks: queue.SimpleQueue[tuple[str, Any]]) -> None:
    """Runs in its own thread: hands every chunk over as soon as it arrives (read1 does not wait to fill a buffer)."""
    try:
        while chunk := response.raw.read1(_core.STREAM_CHUNK):
            chunks.put((_DATA, chunk))
        chunks.put((_END, None))
    except BaseException as exc:  # ends with the connection; the reader converts it
        chunks.put((_FAILED, exc))


class Stream:
    """New messages from GET /v1/stream; see ``MailFetch.stream()``. An iterator: ``next(events)`` and ``for``.

    Reconnects after a cut with Last-Event-ID; before the first event it reads the messages it may have missed
    (since the server's Date of the first connection; skipped when the server sent no Date). Duplicates are dropped.
    """

    def __init__(self, client: MailFetch, to: str | None, tag: str | None, timeout: float | None) -> None:
        _core.check_stream_args(to, tag, timeout)
        self._client = client
        self._timeout = timeout
        self._state = _core.StreamState(to, tag)
        self._phase = "new"  # new -> open -> closed; a fatal error is kept in self._failure
        self._failure: MailFetchError | None = None
        self._response: requests.Response | None = None
        self._request = self._state.request()
        self._secrets: tuple[str, ...] = ()
        self._chunks: queue.SimpleQueue[tuple[str, Any]] | None = None
        self._reader: threading.Thread | None = None
        self._parser = _core.SSEParser()
        self._pending: deque[Message] = deque()
        self._cut: MailFetchError | None = None  # why the connection was lost; a reconnect is due

    def __repr__(self) -> str:
        return f"Stream(to={self._state.to!r}, tag={self._state.tag!r}, {self._phase})"

    def __enter__(self) -> Stream:
        if self._phase != "new":
            raise MailFetchError(_core.STREAM_ENTERED_TWICE)
        self._client._check_open()
        self._phase = "open"
        self._client._streams.add(self)
        try:
            self._connect()  # the first connection: any error is raised at once
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the connection and free the stream slot. Leaving the with block does this."""
        if self._phase in ("new", "open"):
            self._phase = "closed"
        self._disconnect()
        self._client._streams.discard(self)

    def __iter__(self) -> Stream:
        return self

    def __next__(self) -> Message:
        self._check_usable()
        deadline = None if self._timeout is None else time.monotonic() + self._timeout
        self._state.tried = False
        # Messages wait while a gap fill is due: they are returned in order once the list was read.
        while not self._pending or self._state.holds_messages():
            if (error := self._state.take_error()) is not None:
                raise error  # an unreadable message, reported once; the stream goes on
            try:
                if self._response is None:
                    self._reconnect(deadline)
                elif self._state.needs_gap_fill():
                    self._fill_gap_or_cut(deadline)
                else:
                    self._read(deadline)
            except WaitTimeout:
                self._state.out_of_time()
                if self._state.needs_gap_fill() and not self._state.holds_messages():
                    self._read_arrived()  # nothing was read from the stream while the list was due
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

    def _connect(self) -> None:
        """Open a connection and wait for its first line; raise if that fails."""
        self._request = self._state.request()
        response, self._secrets = self._client._open_stream(self._request)
        chunks: queue.SimpleQueue[tuple[str, Any]] = queue.SimpleQueue()
        reader = threading.Thread(target=_pump, args=(response, chunks), name="mailfetch-stream", daemon=True)
        reader.start()
        self._response, self._chunks, self._reader = response, chunks, reader
        self._parser = _core.SSEParser()
        try:
            end = time.monotonic() + _core.STREAM_OPEN_TIMEOUT
            while not self._parser.has_line:
                left = end - time.monotonic()
                if left <= 0 or not self._take(left):
                    raise MailFetchConnectionError(_core.STREAM_NO_FIRST_FRAME)
        except BaseException:  # also a cancelled task or Ctrl-C: never go on with a connection that is half open
            self._disconnect()
            raise
        self._state.on_open(response.headers.get("Date"))

    def _take(self, timeout: float | None) -> bool:
        """Handle the next chunk; False if none came within ``timeout``. A lost connection raises."""
        assert self._chunks is not None
        try:
            kind, value = self._chunks.get(timeout=timeout)
        except queue.Empty:
            return False
        if kind == _DATA:
            for event in self._parser.feed(value):
                message = self._state.handle(event)
                if message is not None:
                    self._pending.append(message)
            if self._parser.retry is not None:
                self._state.retry = self._parser.retry
            return True
        self._disconnect()
        if kind == _END:
            raise MailFetchConnectionError(f"{self._request.method} {self._request.path}: the server closed the stream")
        raise _core.connection_error(self._request, value, self._secrets)

    def _read(self, deadline: float | None) -> None:
        left = None if deadline is None else deadline - time.monotonic()
        try:
            if (left is not None and left <= 0) or not self._take(left):
                raise self._state.timeout_error(self._timeout or 0, None)
        except MailFetchConnectionError as exc:
            self._cut = exc  # reconnect at the next turn of the loop

    def _read_arrived(self) -> None:
        """Take in what the open connection has already received, without waiting."""
        try:
            while self._response is not None and self._take(0):
                pass
        except MailFetchConnectionError as exc:
            self._cut = exc  # reconnect with the next call

    def _reconnect(self, deadline: float | None) -> None:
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
        self._client._sleep(delay)
        self._state.begin_reconnect()
        try:
            self._connect()
        except (APIError, MailFetchConnectionError) as exc:
            self._disconnect()
            self._cut = exc

    def _fill_gap_or_cut(self, deadline: float | None) -> None:
        try:
            self._fill_gap(deadline)
        except (APIError, MailFetchConnectionError) as exc:  # read the list again after the next reconnect
            self._read_arrived()  # or live messages that are already here would be lost with the connection
            self._disconnect()
            self._cut = exc

    def _fill_gap(self, deadline: float | None) -> None:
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
                response = self._client._send(request, _core.READ_TIMEOUT, left)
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
            self._client._sleep(delay)
            if left is not None and delay >= left:
                raise self._state.timeout_error(self._timeout or 0, error) from error
        self._pending = deque(self._state.gap_messages(self._pending))

    def _disconnect(self) -> None:
        """Close the socket for real (shutdown wakes the reading thread), so the server sees it at once."""
        response, self._response, self._chunks = self._response, None, None
        if response is None:
            return
        duplicate = _duplicate(response)
        _shutdown(duplicate)
        if duplicate is not None:
            duplicate.close()
        # Wait for the reading thread before the connection goes back to the pool: when its read fails, urllib3
        # closes the connection object in that thread, and by then it could already serve the next request.
        if self._reader is not None:
            self._reader.join(_READER_END_TIMEOUT)
            self._reader = None
        with contextlib.suppress(Exception):
            response.close()
