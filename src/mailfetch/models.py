"""Response models. Frozen dataclasses; times are timezone-aware datetimes in UTC.

They are built from JSON in ``_core``; fields the API adds later are ignored.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class Usage:
    emails_this_month: int
    emails_today: int
    month_resets_at: datetime


@dataclass(frozen=True)
class Me:
    plan: str
    account_code: str
    domains: tuple[str, ...]
    #: Every limit by name, such as ``emails_per_day``. A plain dict: the API may add keys.
    limits: dict[str, int]
    usage: Usage


@dataclass(frozen=True)
class Sender:
    address: str | None
    name: str | None


@dataclass(frozen=True)
class Code:
    value: str
    source: str
    confidence: str


@dataclass(frozen=True)
class Link:
    url: str
    text: str | None
    kind: str
    source: str


@dataclass(frozen=True)
class Attachment:
    id: str
    filename: str | None
    content_type: str
    size: int


@dataclass(frozen=True)
class Message:
    """A received email.

    Messages from ``messages.list()`` (and the stream) have ``text``, ``html`` and ``headers`` = None;
    ``messages.get()`` and ``wait()`` return the full message. ``headers`` is only set by ``get(id, headers=True)``.
    """

    id: str
    to: str
    routing: str
    tag: str | None
    domain: str
    from_: Sender
    envelope_from: str | None
    subject: str | None
    received_at: datetime
    expires_at: datetime
    codes: tuple[Code, ...]
    links: tuple[Link, ...]
    attachments: tuple[Attachment, ...]
    size: int
    parse_failed: bool
    text: str | None = None
    html: str | None = None
    headers: dict[str, list[str]] | None = None

    @property
    def code(self) -> str | None:
        """Value of ``codes[0]``, the best guess, or None. Also a low-confidence one: see ``codes`` for that."""
        return self.codes[0].value if self.codes else None

    @property
    def link(self) -> str | None:
        """URL of ``links[0]``, the likely action link, or None."""
        return self.links[0].url if self.links else None


@dataclass(frozen=True)
class Address:
    """A claimed address."""

    id: str
    address: str
    local: str
    domain: str
    created_at: datetime


@dataclass(frozen=True)
class Webhook:
    id: str
    url: str
    #: An exact address (with @) or an exact tag; None: every message.
    filter_to: str | None
    #: False after MailFetch disabled it because deliveries kept failing; see ``webhooks.enable()``.
    active: bool
    consecutive_failures: int
    failing_since: datetime | None
    created_at: datetime


@dataclass(frozen=True)
class WebhookCreated(Webhook):
    """The answer of ``webhooks.create()``: the only time the signing secret is shown. Store it now."""

    #: Signing secret (``whsec_…``) for ``verify_webhook``. Not shown by repr().
    secret: str = field(repr=False)


@dataclass(frozen=True)
class Delivery:
    """One event for a webhook, with the result of its latest attempt."""

    id: str
    webhook_id: str
    event: str
    test: bool
    message_id: str | None
    #: pending, delivered or failed
    status: str
    attempt: int
    status_code: int | None
    error: str | None
    next_attempt_at: datetime | None
    delivered_at: datetime | None
    created_at: datetime


@dataclass(frozen=True)
class WebhookEvent:
    """A verified webhook request body, from ``parse_webhook()``."""

    event: str
    created_at: datetime
    #: True for an event sent by ``webhooks.test()``; then ``data`` is a sample message.
    test: bool
    data: Message
