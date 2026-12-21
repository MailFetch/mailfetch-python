"""Everything the SDK knows about the MailFetch API, without any I/O.

Validation, building requests, encoding URLs, parsing responses into models or errors, the retry decision and the
arithmetic of the wait deadline. MailFetch and AsyncMailFetch only send, sleep and loop.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import re
import secrets
import time
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, NamedTuple, TypeVar
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from ._version import __version__
from .errors import (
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
    WaitTimeout,
    WebhookSignatureError,
)
from .models import (
    Address,
    Attachment,
    Code,
    Delivery,
    Link,
    Me,
    Message,
    Sender,
    Usage,
    Webhook,
    WebhookCreated,
    WebhookEvent,
)

T = TypeVar("T")

DEFAULT_BASE_URL = "https://api.mailfetch.dev"
USER_AGENT = f"mailfetch-python/{__version__}"
KEY_ENV = "MAILFETCH_KEY"
CLOSED_MESSAGE = "the client is closed"
PROXY_SCHEMES = ("http", "https")

CONNECT_TIMEOUT = 10.0  # seconds, every request
READ_TIMEOUT = 30.0  # seconds, every request except wait
WAIT_READ_MARGIN = 15.0  # the read timeout of a wait request is the asked wait plus this
MAX_WAIT_PER_REQUEST = 60  # the API waits at most 60 s per request
WAIT_RETRY_DELAY = 1.0  # sleep after a cut connection or a 5xx during wait
MAX_ATTEMPTS = 3
BACKOFF = (0.5, 1.0)  # sleep before attempt 2 and 3 after a cut connection or a 5xx
DEFAULT_RETRY_AFTER = 1.0  # 429 without retry_after
MAX_RETRY_AFTER = 60.0  # a 429 asking for longer is raised to the caller instead of slept
MAX_PAGE_SIZE = 100

TAG_PATTERN = re.compile(r"[a-z0-9_-]+(\.[a-z0-9_-]+)*")
TAG_MAX_LENGTH = 40
RANDOM_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789"
RANDOM_LENGTH = 8

ERROR_CLASSES: dict[int, type[APIError]] = {
    401: AuthenticationError,
    402: LimitReachedError,
    403: PermissionDeniedError,
    404: NotFoundError,
    409: ConflictError,
    422: ValidationError,
    429: RateLimitError,
}


# ---------------------------------------------------------------- requests and responses


@dataclass(frozen=True)
class Request:
    method: str
    path: str  # already encoded
    params: dict[str, str] = field(default_factory=dict)
    body: bytes | None = None
    #: Safe to send again after a cut connection or a 5xx (the docs: reading, waiting, deleting, claiming).
    resend: bool = True
    #: Added to a connection error of a request that is not resent.
    note: str | None = None
    #: Extra headers of this request (they replace the defaults).
    headers: dict[str, str] = field(default_factory=dict)


class Response(NamedTuple):
    status: int
    headers: dict[str, str]  # names in lower case
    body: bytes


def build_url(base_url: str, request: Request) -> str:
    """The full URL; path and query are encoded here, once, for both clients."""
    url = base_url + request.path
    if request.params:
        url += "?" + "&".join(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in request.params.items())
    return url


def request_headers(request: Request) -> dict[str, str]:
    """Headers without Authorization: each client adds it in its own way, so that ~/.netrc never replaces it."""
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if request.body is not None:
        headers["Content-Type"] = "application/json"
    return {**headers, **request.headers}


def authorization(api_key: str) -> str:
    return f"Bearer {api_key}"


def resolve_api_key(api_key: str | None, from_env: str | None) -> str:
    key = (api_key if api_key is not None else from_env or "").strip()
    if not key:
        raise MailFetchError(f"No API key: pass api_key or set {KEY_ENV}.")
    if not all("\x21" <= ch <= "\x7e" for ch in key):
        raise MailFetchError("The API key contains characters that cannot be sent in a header.")
    return key


def check_base_url(base_url: str) -> str:
    if not base_url.startswith(("https://", "http://")) or "?" in base_url or "#" in base_url:
        raise ValueError(f"base_url must be an http(s) URL without query: {base_url!r}")
    return base_url.rstrip("/")


def redact(text: str, secrets: tuple[str, ...]) -> str:
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            text = text.replace(secret, "***")
    return text


def connection_error(request: Request, exc: BaseException, secrets: tuple[str, ...]) -> MailFetchConnectionError:
    """Our exception for a network problem or HTTP timeout of the underlying library; secrets are masked."""
    text = f"{request.method} {request.path}: {type(exc).__name__}: {exc}"
    if request.note:
        text += f". {request.note}"
    return MailFetchConnectionError(redact(text, secrets))


# ---------------------------------------------------------------- proxies from the environment


def select_proxy(url_scheme: str, proxies: Mapping[str, str], bypass: bool) -> str | None:
    """The proxy URL for the API, chosen the same way for both clients, or None for a direct connection.

    ``proxies`` is ``urllib.request.getproxies()`` (HTTPS_PROXY, HTTP_PROXY, ALL_PROXY), ``bypass`` is
    ``urllib.request.proxy_bypass(host)`` (NO_PROXY). An unsupported scheme (socks…) is a configuration mistake:
    MailFetchError, never retried and never a silent direct connection.
    """
    if bypass:
        return None
    for key in (url_scheme, "all"):
        value = proxies.get(key)
        if value:
            if "://" not in value:
                value = "http://" + value
            scheme = value.split("://", 1)[0].lower()
            if scheme not in PROXY_SCHEMES:
                raise MailFetchError(
                    f"Unsupported proxy scheme {scheme!r} in {key.upper()}_PROXY: use an http:// or https:// proxy."
                )
            return value
    return None


def split_proxy(proxy_url: str) -> tuple[str, str | None]:
    """The proxy URL without credentials, and the Proxy-Authorization value for them (or None)."""
    parts = urlsplit(proxy_url)
    if parts.username is None:
        return proxy_url, None
    credentials = f"{unquote(parts.username)}:{unquote(parts.password or '')}"
    netloc = parts.netloc.rsplit("@", 1)[1]
    clean = urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
    return clean, "Basic " + base64.b64encode(credentials.encode()).decode()


def proxy_secrets(proxy_url: str | None) -> tuple[str, ...]:
    """Parts of a proxy URL that must never appear in an error text."""
    if not proxy_url or "@" not in proxy_url:
        return ()
    parts = urlsplit(proxy_url)
    userinfo = parts.netloc.rsplit("@", 1)[0]
    found = [userinfo, parts.password or "", unquote(parts.password or "")]
    return tuple(secret for secret in found if secret)


def _segment(value: str, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string")
    return quote(value, safe="")


def _required(value: str, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _query(**params: str | None) -> dict[str, str]:
    return {k.rstrip("_"): v for k, v in params.items() if v is not None}


# ---------------------------------------------------------------- one builder per endpoint


def me_request() -> Request:
    return Request("GET", "/v1/me")


def domains_request() -> Request:
    return Request("GET", "/v1/domains")


def wait_request(to: str, since: str | None, seconds: int, from_: str | None, subject: str | None) -> Request:
    params = _query(to=_required(to, "to"), since=since, timeout=str(seconds), from_=from_, subject=subject)
    return Request("GET", "/v1/wait", params)


def list_messages_request(
    *,
    to: str | None,
    tag: str | None,
    domain: str | None,
    from_: str | None,
    subject: str | None,
    since: datetime | None,
    page_size: int,
    cursor: str | None,
) -> Request:
    since_text = format_since(since) if since is not None else None
    params = _query(
        to=to,
        tag=tag,
        domain=domain,
        from_=from_,
        subject=subject,
        since=since_text,
        limit=str(page_size),
        cursor=cursor,
    )
    return Request("GET", "/v1/messages", params)


def get_message_request(message_id: str, headers: bool) -> Request:
    params = {"include": "headers"} if headers else {}
    return Request("GET", f"/v1/messages/{_segment(message_id, 'message_id')}", params)


def raw_request(message_id: str) -> Request:
    return Request("GET", f"/v1/messages/{_segment(message_id, 'message_id')}/raw")


def attachment_request(message_id: str, attachment_id: str) -> Request:
    path = f"/v1/messages/{_segment(message_id, 'message_id')}/attachments/{_segment(attachment_id, 'attachment_id')}"
    return Request("GET", path)


def delete_message_request(message_id: str) -> Request:
    return Request("DELETE", f"/v1/messages/{_segment(message_id, 'message_id')}")


def delete_all_request(to: str) -> Request:
    return Request("DELETE", "/v1/messages", {"to": _required(to, "to")})


def claim_request(local: str, domain: str) -> Request:
    body = {"local": _required(local, "local"), "domain": _required(domain, "domain")}
    return Request("POST", "/v1/addresses", body=json.dumps(body).encode())


def list_addresses_request() -> Request:
    return Request("GET", "/v1/addresses")


def release_request(address: str) -> Request:
    return Request("DELETE", f"/v1/addresses/{_segment(address, 'address')}")


def list_webhooks_request() -> Request:
    return Request("GET", "/v1/webhooks")


def create_webhook_request(url: str, filter_to: str | None) -> Request:
    body = {"url": _required(url, "url"), "filter_to": filter_to}
    note = "The webhook may have been created: check webhooks.list() before creating it again."
    return Request("POST", "/v1/webhooks", body=json.dumps(body).encode(), resend=False, note=note)


def delete_webhook_request(webhook_id: str) -> Request:
    return Request("DELETE", f"/v1/webhooks/{_segment(webhook_id, 'webhook_id')}")


def enable_webhook_request(webhook_id: str) -> Request:
    return Request("POST", f"/v1/webhooks/{_segment(webhook_id, 'webhook_id')}/enable")  # idempotent


def test_webhook_request(webhook_id: str) -> Request:
    # A resend returns the test delivery that is still pending (200) or, at worst, queues one more test event.
    return Request("POST", f"/v1/webhooks/{_segment(webhook_id, 'webhook_id')}/test")


def deliveries_request(webhook_id: str, page_size: int, cursor: str | None) -> Request:
    params = _query(limit=str(page_size), cursor=cursor)
    return Request("GET", f"/v1/webhooks/{_segment(webhook_id, 'webhook_id')}/deliveries", params)


def retry_delivery_request(webhook_id: str, delivery_id: str) -> Request:
    path = f"/v1/webhooks/{_segment(webhook_id, 'webhook_id')}/deliveries/{_segment(delivery_id, 'delivery_id')}/retry"
    # Not resent: a second call after a cut can make a second real attempt at the receiving server.
    note = "The delivery may have been retried: check webhooks.deliveries() before retrying it again."
    return Request("POST", path, resend=False, note=note)


# ---------------------------------------------------------------- values


def format_since(since: datetime) -> str:
    """UTC with milliseconds, rounded down: 2026-11-28T14:03:11.123Z. Only an aware datetime."""
    if not isinstance(since, datetime):
        raise TypeError(f"since must be a datetime, not {type(since).__name__}")
    if since.tzinfo is None or since.utcoffset() is None:
        raise ValueError("since must be timezone-aware, for example datetime.now(timezone.utc)")
    utc = since.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S") + f".{utc.microsecond // 1000:03d}Z"


def wait_since(after: Message | None, since: datetime | None) -> str | None:
    """The since value of a wait: from ``since``, or 1 ms after the message ``after``, or None."""
    if after is not None and since is not None:
        raise ValueError("pass after or since, not both")
    if after is not None:
        if not isinstance(after, Message):
            raise TypeError(f"after must be a Message, not {type(after).__name__}")
        return format_since(after.received_at + timedelta(milliseconds=1))
    return format_since(since) if since is not None else None


def check_tag(tag: str) -> None:
    """Raise ValueError unless ``<tag>-<8 random>`` is a valid tag (1-40 characters, a-z 0-9 - _, inner dots)."""
    if not isinstance(tag, str):
        raise TypeError(f"tag must be a string, not {type(tag).__name__}")
    if not tag:
        raise ValueError("tag must not be empty")
    full = f"{tag}-{'0' * RANDOM_LENGTH}"
    if len(full) > TAG_MAX_LENGTH:
        raise ValueError(f"tag {tag!r} is too long: at most {TAG_MAX_LENGTH - RANDOM_LENGTH - 1} characters")
    if not TAG_PATTERN.fullmatch(full):
        raise ValueError(f"tag {tag!r} is not valid: use a-z, 0-9, - and _, and single dots inside")


def make_address(tag: str, me: Me, domain: str | None) -> str:
    """``<tag>-<8 random a-z0-9>.<account_code>@<domain>``; domain defaults to the account's first one."""
    check_tag(tag)
    if domain is None:
        if not me.domains:
            raise MailFetchError("The account has no mail domains.")
        domain = me.domains[0]
    elif domain not in me.domains:
        raise ValueError(f"domain {domain!r} is not one of your mail domains (see domains())")
    random_part = "".join(secrets.choice(RANDOM_ALPHABET) for _ in range(RANDOM_LENGTH))
    return f"{tag}-{random_part}.{me.account_code}@{domain}"


def check_wait_timeout(timeout: float) -> None:
    if isinstance(timeout, bool) or not isinstance(timeout, int | float) or not timeout > 0 or math.isinf(timeout):
        raise ValueError(f"timeout must be a positive number of seconds, not {timeout!r}")


def check_limit(limit: int | None) -> None:
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
        raise ValueError(f"limit must be None or an integer of at least 1, not {limit!r}")


def page_size(limit: int | None, returned: int) -> int:
    return MAX_PAGE_SIZE if limit is None else min(MAX_PAGE_SIZE, limit - returned)


# ---------------------------------------------------------------- JSON -> models


def parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def me_from_json(data: dict[str, Any]) -> Me:
    usage = data["usage"]
    return Me(
        plan=data["plan"],
        account_code=data["account_code"],
        domains=tuple(data["domains"]),
        limits=dict(data["limits"]),
        usage=Usage(
            emails_this_month=usage["emails_this_month"],
            emails_today=usage["emails_today"],
            month_resets_at=parse_time(usage["month_resets_at"]),
        ),
    )


def domains_from_json(data: dict[str, Any]) -> list[str]:
    return list(data["domains"])


def message_from_json(data: dict[str, Any]) -> Message:
    sender = data["from"]
    return Message(
        id=data["id"],
        to=data["to"],
        routing=data["routing"],
        tag=data["tag"],
        domain=data["domain"],
        from_=Sender(address=sender["address"], name=sender["name"]),
        envelope_from=data["envelope_from"],
        subject=data["subject"],
        received_at=parse_time(data["received_at"]),
        expires_at=parse_time(data["expires_at"]),
        codes=tuple(Code(value=c["value"], source=c["source"], confidence=c["confidence"]) for c in data["codes"]),
        links=tuple(Link(url=x["url"], text=x["text"], kind=x["kind"], source=x["source"]) for x in data["links"]),
        attachments=tuple(
            Attachment(id=a["id"], filename=a["filename"], content_type=a["content_type"], size=a["size"])
            for a in data["attachments"]
        ),
        size=data["size"],
        parse_failed=data["parse_failed"],
        text=data.get("text"),
        html=data.get("html"),
        headers=data.get("headers"),
    )


def message_page_from_json(data: dict[str, Any]) -> tuple[list[Message], str | None]:
    return [message_from_json(m) for m in data["messages"]], data["next_cursor"]


def address_from_json(data: dict[str, Any]) -> Address:
    return Address(
        id=data["id"],
        address=data["address"],
        local=data["local"],
        domain=data["domain"],
        created_at=parse_time(data["created_at"]),
    )


def addresses_from_json(data: dict[str, Any]) -> list[Address]:
    return [address_from_json(a) for a in data["addresses"]]


def _optional_time(value: str | None) -> datetime | None:
    return parse_time(value) if value is not None else None


def webhook_from_json(data: dict[str, Any]) -> Webhook:
    return Webhook(**_webhook_fields(data))


def webhook_created_from_json(data: dict[str, Any]) -> WebhookCreated:
    return WebhookCreated(**_webhook_fields(data), secret=data["secret"])


def _webhook_fields(data: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": data["id"],
        "url": data["url"],
        "filter_to": data["filter_to"],
        "active": data["active"],
        "consecutive_failures": data["consecutive_failures"],
        "failing_since": _optional_time(data["failing_since"]),
        "created_at": parse_time(data["created_at"]),
    }


def webhooks_from_json(data: dict[str, Any]) -> list[Webhook]:
    return [webhook_from_json(w) for w in data["webhooks"]]


def delivery_from_json(data: dict[str, Any]) -> Delivery:
    return Delivery(
        id=data["id"],
        webhook_id=data["webhook_id"],
        event=data["event"],
        test=data["test"],
        message_id=data["message_id"],
        status=data["status"],
        attempt=data["attempt"],
        status_code=data["status_code"],
        error=data["error"],
        next_attempt_at=_optional_time(data["next_attempt_at"]),
        delivered_at=_optional_time(data["delivered_at"]),
        created_at=parse_time(data["created_at"]),
    )


def delivery_page_from_json(data: dict[str, Any]) -> tuple[list[Delivery], str | None]:
    return [delivery_from_json(d) for d in data["deliveries"]], data["next_cursor"]


def webhook_event_from_json(data: dict[str, Any]) -> WebhookEvent:
    test = data.get("test", False)
    if not isinstance(test, bool):
        raise TypeError("test is not a boolean")
    return WebhookEvent(
        event=data["event"],
        created_at=parse_time(data["created_at"]),
        test=test,
        data=message_from_json(data["data"]),
    )


def parse_body(body: bytes, build: Callable[[Any], T]) -> T:
    """Decode a successful JSON body with ``build``; anything unexpected becomes a MailFetchError."""
    return parse_with(lambda raw: build(json.loads(raw)), body)


def parse_with(build: Callable[[Any], T], data: Any) -> T:
    try:
        return build(data)
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        raise MailFetchError(f"Unexpected response from the API ({type(exc).__name__}: {exc})"[:300]) from None


# ---------------------------------------------------------------- errors and retries


def error_from_response(response: Response) -> APIError | None:
    """None for 2xx; otherwise the APIError, also for a body that is not our JSON (a proxy's 502)."""
    status = response.status
    if 200 <= status < 300:
        return None
    request_id = response.headers.get("x-request-id")
    detail: Any = None
    try:
        data = json.loads(response.body)
        detail = data["error"]
        request_id = data.get("request_id") or request_id
    except (ValueError, KeyError, TypeError):
        pass
    if isinstance(detail, dict) and isinstance(detail.get("code"), str):
        code = detail["code"]
        message = str(detail.get("message") or "")
        retryable = bool(detail.get("retryable"))
        retry_after = _number(detail.get("retry_after"))
    else:
        code = f"http_{status}"
        message = f"HTTP {status} without a MailFetch error body"
        retryable = status == 429 or status >= 500
        retry_after = _number(response.headers.get("retry-after"))
    cls = ERROR_CLASSES.get(status, APIError)
    return cls(status, code, message, retryable, request_id, retry_after)


def _number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number >= 0 and math.isfinite(number) else None


def retry_delay(request: Request, attempt: int, error: MailFetchError) -> float | None:
    """Seconds to sleep before sending ``request`` again after ``attempt`` failed with ``error``, or None."""
    if attempt >= MAX_ATTEMPTS:
        return None
    if isinstance(error, RateLimitError):
        delay = error.retry_after if error.retry_after is not None else DEFAULT_RETRY_AFTER
        return delay if delay <= MAX_RETRY_AFTER else None
    if not request.resend:
        return None
    if isinstance(error, MailFetchConnectionError) or (
        isinstance(error, APIError) and error.status >= 500 and error.retryable
    ):
        return BACKOFF[attempt - 1]
    return None


def may_have_succeeded(error: MailFetchError) -> bool:
    """After this error, the request may still have been done on the server (cut connection, 5xx)."""
    return not isinstance(error, RateLimitError)


def is_done_delete(request: Request, error: MailFetchError, resent: bool) -> bool:
    """A DELETE resent after a cut connection or 5xx that now answers 404 was done by an earlier attempt."""
    return request.method == "DELETE" and resent and isinstance(error, NotFoundError)


# ---------------------------------------------------------------- wait


def wait_seconds(deadline: float, now: float) -> int | None:
    """Seconds to ask the API for in the next wait request (integer, rounded up, at most 60), or None when over."""
    left = deadline - now
    if left <= 0:
        return None
    return min(MAX_WAIT_PER_REQUEST, math.ceil(left))


def wait_read_timeout(seconds: int) -> float:
    """HTTP read timeout of a wait request: longer than the wait itself."""
    return seconds + WAIT_READ_MARGIN


def wait_retry_delay(error: MailFetchError, deadline: float, now: float) -> float | None:
    """Sleep before the next wait request after ``error``, never past the deadline; None: raise ``error``."""
    if isinstance(error, RateLimitError):
        delay = error.retry_after if error.retry_after is not None else DEFAULT_RETRY_AFTER
    elif isinstance(error, MailFetchConnectionError):
        delay = WAIT_RETRY_DELAY
    elif isinstance(error, APIError) and error.status >= 500 and error.retryable:
        delay = error.retry_after if error.retry_after is not None else WAIT_RETRY_DELAY
    else:
        return None
    return max(0.0, min(delay, deadline - now))


def wait_timeout_error(to: str, timeout: float, last_error: MailFetchError | None) -> WaitTimeout:
    text = f"No email to {to} within {timeout:g} seconds"
    if last_error is not None:
        text += f"; last error: {last_error}"
    return WaitTimeout(text, to, timeout)


# ---------------------------------------------------------------- webhook signatures

_now: Callable[[], float] = time.time  # the receiver's clock; tests replace it
_T_PATTERN = re.compile(r"[0-9]{1,15}")
_V1_PATTERN = re.compile(r"[0-9a-f]{64}")
MAX_SIGNATURES = 5  # v1 parts checked; more than one only while the API rotates a secret
_STR_BODY = (
    "body must be the raw request body as bytes, exactly as received (for example request.get_data() in Flask "
    "or await request.body() in FastAPI), not str: parsed and re-encoded JSON has other bytes"
)


def verify_webhook(body: bytes, signature: str, secret: str, tolerance: int = 300) -> bool:
    """True if ``signature`` (the MailFetch-Signature header) was made for ``body`` with ``secret`` (``whsec_…``)
    no more than ``tolerance`` seconds from now. A missing or malformed header is False, never an exception.

    ``body`` must be the raw request body (bytes); a str is a TypeError. The secret is configuration: not a str is a
    TypeError, an empty one a ValueError. Several ``v1`` parts (a secret rotation) are allowed: True if one matches.
    """
    if isinstance(body, str):
        raise TypeError(_STR_BODY)
    if not isinstance(body, bytes | bytearray):
        raise TypeError(f"body must be bytes, not {type(body).__name__}")
    if not isinstance(secret, str):
        raise TypeError(f"secret must be a str (whsec_…), not {type(secret).__name__}")
    if not secret:
        raise ValueError("secret is empty: pass the webhook's signing secret (whsec_…), for example from your settings")
    if not isinstance(signature, str):
        return False
    sent_at: str | None = None
    given: list[str] = []
    for part in signature.split(","):
        name, separator, value = part.strip().partition("=")
        if not separator:
            return False
        if name == "t":
            if sent_at is not None:
                return False  # a repeated t
            sent_at = value
        elif name == "v1":
            given.append(value)
    if sent_at is None or not _T_PATTERN.fullmatch(sent_at) or not given or len(given) > MAX_SIGNATURES:
        return False
    if not all(_V1_PATTERN.fullmatch(value) for value in given):
        return False
    if abs(_now() - int(sent_at)) > tolerance:
        return False
    expected = hmac.new(secret.encode(), f"{sent_at}.".encode() + bytes(body), hashlib.sha256).hexdigest()
    matches = [hmac.compare_digest(expected, value) for value in given]  # each compared, no early exit
    return any(matches)


def parse_webhook(body: bytes, signature: str, secret: str, tolerance: int = 300) -> WebhookEvent:
    """Verify the request like ``verify_webhook``, then return its event. Raises WebhookSignatureError if the
    signature does not match, and MailFetchError if a verified body is not a MailFetch event. The body and the
    secret are checked like in ``verify_webhook`` (TypeError, ValueError)."""
    if not verify_webhook(body, signature, secret, tolerance):
        raise WebhookSignatureError("The MailFetch-Signature does not match this body and secret, or is too old.")
    return parse_body(bytes(body), webhook_event_from_json)


# ---------------------------------------------------------------- stream (Server-Sent Events)

STREAM_READ_TIMEOUT = 40.0  # a ping comes every 15 s: 40 s without any byte is a dead connection
STREAM_OPEN_TIMEOUT = 10.0  # after the 200, the first line ("retry:") must arrive within this
STREAM_RECONNECT_FOR = 60.0  # reconnecting without success for this long ends the stream
STREAM_DEFAULT_RETRY = 3.0  # seconds before a reconnect, until the server sends "retry:"
STREAM_RATE_LIMIT_DELAYS = (1.0, 2.0, 4.0)  # 429 on a reconnect: the old slot may still be taken
STREAM_GAP_MARGIN = 0.05  # a list request that fails with less time left than this was ended by our own limit
STREAM_SEEN_LIMIT = 1000  # ids remembered to drop duplicates; the oldest is forgotten first
STREAM_CHUNK = 65536
STREAM_DEFAULT_TIMEOUT = 60.0
STREAM_FATAL_STATUSES = frozenset({401, 403, 404, 422})
STREAM_OUTSIDE_WITH = "use the stream in a with block: with mf.stream(...) as events"
STREAM_ENDED = "the stream is closed: its with block has ended"
STREAM_ENTERED_TWICE = "a stream can be entered only once: call mf.stream() again"
STREAM_NO_FIRST_FRAME = "the stream opened but sent nothing within 10 seconds"

_EOL = re.compile(rb"\r\n|\r|\n")


@dataclass(frozen=True)
class SSEEvent:
    id: str | None
    event: str
    data: str


class SSEParser:
    """Server-Sent Events from bytes, chunk by chunk; no I/O.

    A chunk may end inside a line or inside a UTF-8 character: only whole lines are decoded. Lines end with LF,
    CRLF or CR. Comments (``:``) are skipped; ``data`` lines are joined with LF; ``retry`` is kept in seconds.
    """

    def __init__(self) -> None:
        self._buffer = b""
        self._data: list[str] = []
        self._event = ""
        self._id: str | None = None
        self.retry: float | None = None
        self.has_line = False  # at least one whole line arrived

    def feed(self, chunk: bytes) -> list[SSEEvent]:
        self._buffer += chunk
        events: list[SSEEvent] = []
        while (match := _EOL.search(self._buffer)) is not None:
            if match.group() == b"\r" and match.end() == len(self._buffer):
                break  # a CR at the end may be the first half of CRLF
            line, self._buffer = self._buffer[: match.start()], self._buffer[match.end() :]
            event = self._line(line.decode("utf-8", "replace"))
            if event is not None:
                events.append(event)
        return events

    def _line(self, line: str) -> SSEEvent | None:
        if not self.has_line:
            self.has_line = True
            line = line.removeprefix("\ufeff")
        if line == "":
            return self._dispatch()
        if line.startswith(":"):
            return None
        name, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if name == "data":
            self._data.append(value)
        elif name == "event":
            self._event = value
        elif name == "id" and "\0" not in value:
            self._id = value
        elif name == "retry" and value.isascii() and value.isdigit():
            self.retry = int(value) / 1000
        return None

    def _dispatch(self) -> SSEEvent | None:
        event = SSEEvent(self._id, self._event or "message", "\n".join(self._data)) if self._data else None
        self._data, self._event, self._id = [], "", None
        return event


def check_stream_args(to: str | None, tag: str | None, timeout: float | None) -> None:
    for name, value in (("to", to), ("tag", tag)):
        if value is not None and (not isinstance(value, str) or not value):
            raise ValueError(f"{name} must be None or a non-empty string")
    if timeout is not None:
        check_wait_timeout(timeout)


def stream_request(to: str | None, tag: str | None, last_event_id: str | None) -> Request:
    headers = {"Accept": "text/event-stream", "Accept-Encoding": "identity"}  # no compression: no buffering
    if last_event_id is not None:
        headers["Last-Event-ID"] = last_event_id
    return Request("GET", "/v1/stream", _query(to=to, tag=tag), headers=headers)


def stream_message(event: SSEEvent) -> Message | None:
    """The message of a ``message.received`` event; other event types are ignored (None)."""
    if event.event != "message.received":
        return None
    return parse_body(event.data.encode(), stream_message_from_json)


def stream_message_from_json(data: dict[str, Any]) -> Message:
    """Like message_from_json; the stream also needs an id that it can remember and compare."""
    message = message_from_json(data)
    if not isinstance(message.id, str):
        raise TypeError("id is not a string")
    return message


def gap_page_from_json(data: dict[str, Any]) -> tuple[list[Any], str | None]:
    """One page of the list with its items not parsed yet: one unreadable item must not take the others with it."""
    items, cursor = data["messages"], data["next_cursor"]
    if not isinstance(items, list) or not (cursor is None or isinstance(cursor, str)):
        raise TypeError("not a page of messages")
    return items, cursor


def no_answer_in_time(request: Request) -> str:
    return f"{request.method} {request.path}: no complete answer in the time left"


def in_received_order(messages: list[Message]) -> list[Message]:
    """Oldest first, by received_at, then id."""
    return sorted(messages, key=lambda message: (message.received_at, message.id))


def server_time(date_header: str | None) -> datetime | None:
    """The time of an HTTP Date header, or None when it is missing or not valid."""
    if not date_header:
        return None
    try:
        parsed = parsedate_to_datetime(date_header)
    except (TypeError, ValueError, IndexError):
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else None


@dataclass
class StreamState:
    """Everything a stream remembers across reconnects. Pure: the clients pass in the time."""

    to: str | None
    tag: str | None
    last_id: str | None = None
    #: The server's Date of the first connection minus 1 s; None without a Date header (then no gap fill).
    since: datetime | None = None
    connections: int = 0
    retry: float = STREAM_DEFAULT_RETRY
    outage_started: float | None = None
    rate_limited: int = 0
    #: Set when a reconnect starts before any message was handled; cleared only by a finished gap fill.
    gap_pending: bool = False
    #: The first unreadable message since the last report; next() raises it once, after the messages that came with it.
    unread_error: MailFetchError | None = None
    #: This next() has already tried to reconnect; reset by the clients at the start of each next().
    tried: bool = True
    #: The next page of the list; the pages before it are in _gap_found (accepted only when the list is complete).
    gap_cursor: str | None = None
    #: Calls of next() in a row that ran out of time while the list was due, without one more page.
    gap_late: int = 0
    _gap_found: list[Message] = field(default_factory=list)
    _gap_unreadable: int = 0  # pages in a row that were not a list of messages
    _seen: set[str] = field(default_factory=set)
    _seen_order: deque[str] = field(default_factory=deque)

    def request(self) -> Request:
        return stream_request(self.to, self.tag, self.last_id)

    def on_open(self, date_header: str | None) -> None:
        """The connection is open and sent its first line."""
        self.connections += 1
        if self.connections == 1:
            started = server_time(date_header)
            self.since = started - timedelta(seconds=1) if started is not None else None
        self.outage_started = None
        self.rate_limited = 0

    def begin_reconnect(self) -> None:
        """A reconnect starts. Before any message was handled, the list must be read once connected again
        (only with a server Date). The flag stays until the list was read, also if live events arrive first."""
        self.tried = True
        if self.last_id is None and self.since is not None:
            self.gap_pending = True
        # Emails that arrived between the connections are not in the pages read before: start from the first one.
        self.gap_cursor, self._gap_found = None, []

    def needs_gap_fill(self) -> bool:
        return self.gap_pending

    def gap_filled(self) -> None:
        self.gap_pending = False
        self.gap_cursor, self._gap_found = None, []
        self.gap_late = self._gap_unreadable = 0

    def gap_page(self, body: bytes) -> bool:
        """Take in one page of the list; True when it was the last one.

        A page that is not a list of messages is raised, and read again by the next next(). The second time in a
        row the rest of the list is given up, or it would block the live messages for good.
        """
        try:
            items, self.gap_cursor = parse_body(body, gap_page_from_json)
        except MailFetchError as exc:
            self._gap_unreadable += 1
            if self._gap_unreadable < 2:
                raise
            self._keep_error(exc, None)
            return True
        self.gap_late = self._gap_unreadable = 0
        for item in items:
            try:
                self._gap_found.append(parse_with(stream_message_from_json, item))
            except MailFetchError as exc:
                self._keep_error(exc, item.get("id") if isinstance(item, dict) else None)
        return self.gap_cursor is None

    def gap_messages(self, waiting: Iterable[Message]) -> list[Message]:
        """The list is complete: its unseen messages and the live ones ``waiting``, oldest first."""
        found = [message for message in self._gap_found if self.accept(message)]
        self.gap_filled()
        return in_received_order([*waiting, *found])

    def gap_delay(self, request: Request, attempt: int, error: MailFetchError, left: float | None) -> float | None:
        """Seconds before the list request is sent again, at most ``left`` (then the time is over); None: raise."""
        if left is not None and left < STREAM_GAP_MARGIN and isinstance(error, MailFetchConnectionError):
            return max(0.0, left)  # our own limit ended the attempt: this says nothing about the connection
        delay = retry_delay(request, attempt, error)
        return delay if delay is None or left is None else max(0.0, min(delay, left))

    def holds_messages(self) -> bool:
        """The live messages wait for the list, to be returned in order; but not for good: after two next() in a
        row that ran out of time without a new page they are returned first, and the list is still read later."""
        return self.gap_pending and self.gap_late < 2

    def out_of_time(self) -> None:
        """A next() ended with WaitTimeout."""
        if self.gap_pending:
            self.gap_late += 1

    def handle(self, event: SSEEvent) -> Message | None:
        """The message of a live event, or None: another event type, a duplicate, or unreadable (kept as the
        error to report)."""
        try:
            message = stream_message(event)
        except MailFetchError as exc:
            self._keep_error(exc, event.id)
            self._move_last_id(event.id)  # or the server sends it again after every reconnect
            return None
        return message if message is not None and self.accept(message, event.id) else None

    def take_error(self) -> MailFetchError | None:
        """The error to raise now, once; not while a gap fill is due: its messages come first."""
        if self.gap_pending:
            return None
        error, self.unread_error = self.unread_error, None
        return error

    def _keep_error(self, error: MailFetchError, message_id: Any) -> None:
        """Remember an unreadable message, unless it was reported or returned before. Its key differs from the id:
        a readable copy of it is still returned."""
        known = isinstance(message_id, str) and message_id != ""
        if known and (message_id in self._seen or not self._remember(f"unreadable {message_id}")):
            return
        if self.unread_error is None:
            self.unread_error = error

    def _remember(self, key: str) -> bool:
        """False if ``key`` is one of the last STREAM_SEEN_LIMIT."""
        if key in self._seen:
            return False
        self._seen.add(key)
        self._seen_order.append(key)
        if len(self._seen_order) > STREAM_SEEN_LIMIT:
            self._seen.discard(self._seen_order.popleft())
        return True

    def _move_last_id(self, event_id: str | None) -> None:
        """Only an id that can be sent in a header: a damaged one would break every reconnect."""
        if event_id and event_id.isascii() and event_id.isprintable():
            self.last_id = event_id

    def gap_request(self, cursor: str | None) -> Request:
        return list_messages_request(
            to=self.to,
            tag=self.tag,
            domain=None,
            from_=None,
            subject=None,
            since=self.since,
            page_size=MAX_PAGE_SIZE,
            cursor=cursor,
        )

    def accept(self, message: Message, event_id: str | None = None) -> bool:
        """True for a message not seen before; it becomes the last handled one."""
        if not self._remember(message.id):
            return False
        self._move_last_id(event_id or message.id)
        return True

    def reconnect_delay(self, error: MailFetchError, now: float) -> float | None:
        """Seconds before the next reconnect after ``error``, or None: the stream ends (see ``gave_up``)."""
        if isinstance(error, RateLimitError):
            # Only a failed attempt counts, not a next() that ran out of time before it could try.
            if self.tried or self.rate_limited == 0:
                if self.rate_limited >= len(STREAM_RATE_LIMIT_DELAYS):
                    return None
                self.rate_limited += 1
            return STREAM_RATE_LIMIT_DELAYS[self.rate_limited - 1]
        if isinstance(error, APIError) and (error.status in STREAM_FATAL_STATUSES or not error.retryable):
            return None
        if self.outage_started is None:
            self.outage_started = now
        if self.tried and now - self.outage_started >= STREAM_RECONNECT_FOR:
            return None  # only after a failed attempt in this next(): the caller may have paused for minutes
        return self.retry

    def gave_up(self, error: MailFetchError) -> MailFetchError:
        """The error that ends the stream: an API error that ends it at once, or a connection error after
        reconnecting failed for STREAM_RECONNECT_FOR seconds."""
        if isinstance(error, RateLimitError) or (
            isinstance(error, APIError) and (error.status in STREAM_FATAL_STATUSES or not error.retryable)
        ):
            return error
        return MailFetchConnectionError(
            f"The stream could not reconnect for {STREAM_RECONNECT_FOR:g} seconds; last error: {error}"
        )

    def final_cause(self, failure: MailFetchError, cut: MailFetchError) -> MailFetchError | None:
        """The ``__cause__`` for raising ``failure``: never the exception itself."""
        return None if failure is cut else cut

    def timeout_error(self, timeout: float, last_error: MailFetchError | None) -> WaitTimeout:
        target = self.to or (f"tag {self.tag}" if self.tag else "the account")
        text = f"No new email to {target} on the stream within {timeout:g} seconds"
        if last_error is not None:
            text += f"; last error: {last_error}"
        return WaitTimeout(text, self.to or self.tag or "", timeout)
