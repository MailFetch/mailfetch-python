"""Official Python SDK for MailFetch, the email testing API: https://mailfetch.dev/docs"""

from ._async import AsyncMailFetch
from ._core import parse_webhook, verify_webhook
from ._sync import MailFetch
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

__all__ = [
    "APIError",
    "Address",
    "AsyncMailFetch",
    "Attachment",
    "AuthenticationError",
    "Code",
    "Delivery",
    "ConflictError",
    "LimitReachedError",
    "Link",
    "MailFetch",
    "MailFetchConnectionError",
    "MailFetchError",
    "Me",
    "Message",
    "NotFoundError",
    "PermissionDeniedError",
    "RateLimitError",
    "Sender",
    "Usage",
    "ValidationError",
    "WaitTimeout",
    "Webhook",
    "WebhookCreated",
    "WebhookEvent",
    "WebhookSignatureError",
    "__version__",
    "parse_webhook",
    "verify_webhook",
]
