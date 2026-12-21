"""Exceptions. Every failure of the SDK is a MailFetchError."""

from __future__ import annotations


class MailFetchError(Exception):
    """Base class of every error raised by this package."""


class APIError(MailFetchError):
    """The API answered with an error status.

    Decide by ``code`` and ``retryable``; ``message`` is for people and can change.
    """

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        retryable: bool,
        request_id: str | None,
        retry_after: float | None = None,
    ) -> None:
        text = f"{status} {code}: {message}"
        if request_id:
            text += f" (request_id {request_id})"
        super().__init__(text)
        self.status = status
        self.code = code
        self.message = message
        self.retryable = retryable
        self.request_id = request_id
        self.retry_after = retry_after


class AuthenticationError(APIError):
    """401: the API key is wrong or revoked. (Without a key the client raises MailFetchError before any request.)"""


class LimitReachedError(APIError):
    """402: the plan allows no more claimed addresses or webhooks."""


class PermissionDeniedError(APIError):
    """403: the key is valid, but the account is suspended."""


class NotFoundError(APIError):
    """404: the message, address, attachment or domain does not exist (or belongs to another account)."""


class ConflictError(APIError):
    """409: for example the address is held by another account."""


class ValidationError(APIError):
    """422: a parameter or field is not valid; ``message`` names it."""


class RateLimitError(APIError):
    """429: too many requests in this second. ``retry_after`` is in seconds, when known."""


class MailFetchConnectionError(MailFetchError):
    """The API could not be reached, the connection was cut, or the HTTP request timed out."""


class WebhookSignatureError(MailFetchError):
    """parse_webhook(): the MailFetch-Signature does not match the body or the secret, is malformed, or is too old."""


class WaitTimeout(MailFetchError):
    """No matching email arrived before the deadline of ``wait()``."""

    def __init__(self, text: str, to: str, timeout: float) -> None:
        super().__init__(text)
        self.to = to
        self.timeout = timeout
