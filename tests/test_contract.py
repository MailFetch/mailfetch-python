"""Our models and tests/openapi.json have exactly the same response fields."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from mailfetch import (
    Address,
    APIError,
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
)

SCHEMAS = json.loads((Path(__file__).parent / "openapi.json").read_text())["components"]["schemas"]

# Responses that only wrap a list (the SDK unwraps them) and request bodies.
WRAPPERS = {
    "MessageList": {"messages", "next_cursor"},
    "AddressList": {"addresses"},
    "Domains": {"domains"},
    "WebhookList": {"webhooks"},
    "DeliveryList": {"deliveries", "next_cursor"},
}
REQUEST_BODIES = {"ClaimIn": {"local", "domain"}, "WebhookIn": {"url", "filter_to"}}
MODELS = {
    "Me": Me,
    "Usage": Usage,
    "Sender": Sender,
    "AttachmentOut": Attachment,
    "AddressOut": Address,
    "MessageFull": Message,
    "WebhookOut": Webhook,
    "WebhookCreated": WebhookCreated,
    "DeliveryOut": Delivery,
}


def json_names(model: type) -> set[str]:
    """Field names as the API spells them (``from_`` is ``from``)."""
    return {field.name.rstrip("_") for field in dataclasses.fields(model)}


def properties(schema: dict[str, Any]) -> set[str]:
    return set(schema["properties"])


@pytest.mark.parametrize(("schema", "model"), MODELS.items())
def test_model_fields_match(schema: str, model: type) -> None:
    assert json_names(model) == properties(SCHEMAS[schema])


def test_listed_message_is_the_full_one_without_text_html_headers() -> None:
    assert properties(SCHEMAS["MessageItem"]) == json_names(Message) - {"text", "html", "headers"}


def test_code_and_link_fields_match() -> None:
    message = SCHEMAS["MessageFull"]["properties"]
    assert json_names(Code) == set(message["codes"]["items"]["properties"])
    assert json_names(Link) == set(message["links"]["items"]["properties"])


def test_error_fields_match() -> None:
    error = APIError(500, "x", "m", True, "req", 1)
    assert properties(SCHEMAS["ErrorDetail"]) == {"code", "message", "retryable", "retry_after"}
    assert all(hasattr(error, name) for name in properties(SCHEMAS["ErrorDetail"]))
    assert properties(SCHEMAS["ErrorBody"]) == {"error", "request_id"}
    assert hasattr(error, "request_id")


def test_wrappers_and_bodies() -> None:
    for name, fields in (WRAPPERS | REQUEST_BODIES).items():
        assert properties(SCHEMAS[name]) == fields, name


def test_no_unknown_schema() -> None:
    """A schema added to openapi.json must get a model (or be listed here on purpose)."""
    known = set(MODELS) | {"MessageItem", "ErrorDetail", "ErrorBody"} | set(WRAPPERS) | set(REQUEST_BODIES)
    assert set(SCHEMAS) == known
