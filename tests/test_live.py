"""Against the real API with real emails. Run with: uv run pytest -m live

Reads only environment variables: MAILFETCH_KEY, and for the tests that send an email SMOKE_SMTP_HOST, _PORT, _USER,
_PASSWORD, _FROM and optional _TLS=starttls|ssl. A test is skipped when its variables are missing. Values are never
printed: the checks only show what failed.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import smtplib
import ssl
from email.message import EmailMessage

import pytest
from clients import make_client
from test_readme import quickstart

from mailfetch import NotFoundError

pytestmark = pytest.mark.live

# Read when the module is imported: the unit-test fixtures remove MAILFETCH_KEY from the environment of each test.
ENVIRONMENT = dict(os.environ)
SMTP_NAMES = [f"SMOKE_SMTP_{n}" for n in ("HOST", "PORT", "USER", "PASSWORD", "FROM")]


def load(names: list[str]) -> dict[str, str]:
    missing = [name for name in names if not ENVIRONMENT.get(name)]
    if missing:
        pytest.skip(f"environment variables missing: {', '.join(missing)}")
    return {name: value for name, value in ENVIRONMENT.items() if name in names or name.startswith("SMOKE_SMTP_")}


def send_email(smtp: dict[str, str], to: str, subject: str, text: str) -> None:
    email = EmailMessage()
    email["From"] = smtp["SMOKE_SMTP_FROM"]
    email["To"] = to
    email["Subject"] = subject
    email.set_content(text)
    port = int(smtp["SMOKE_SMTP_PORT"])
    tls = smtp.get("SMOKE_SMTP_TLS") or ("ssl" if port == 465 else "starttls")
    context = ssl.create_default_context()
    try:
        if tls == "ssl":
            server: smtplib.SMTP = smtplib.SMTP_SSL(smtp["SMOKE_SMTP_HOST"], port, context=context, timeout=30)
        elif tls == "starttls":
            server = smtplib.SMTP(smtp["SMOKE_SMTP_HOST"], port, timeout=30)
            server.starttls(context=context)
        else:
            raise ValueError("SMOKE_SMTP_TLS must be starttls or ssl")  # never plain text
        with server:
            server.login(smtp["SMOKE_SMTP_USER"], smtp["SMOKE_SMTP_PASSWORD"])
            server.send_message(email)
    except Exception as exc:  # report the kind only: the text may contain server details
        failure = type(exc).__name__
    else:
        return
    pytest.fail(f"Sending the email over SMTP failed: {failure}")


def check(ok: bool, what: str) -> None:
    """Fail without showing values (they could contain addresses or SMTP details)."""
    if not ok:
        pytest.fail(f"failed: {what}")


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_one_real_email(kind: str) -> None:
    """One email per run and client kind: run one kind with -k sync or -k async to send only one."""
    key = load(["MAILFETCH_KEY"])["MAILFETCH_KEY"]
    smtp = load(SMTP_NAMES)
    code = f"{secrets.randbelow(10**6):06d}"

    with asyncio.Runner() as runner, make_client(kind, runner, key, "https://api.mailfetch.dev") as mf:
        to = mf.new_address("sdk-live")
        send_email(smtp, to, f"MailFetch SDK live test {code}", f"Your verification code is {code}.")

        message = mf.wait(to, timeout=90)
        check(message.code == code, "wait() returned the email with the code")
        check(message.to == to, "the email was sent to the new address")

        full = mf.messages.get(message.id, headers=True)
        check(full.text is not None and code in full.text, "get() has the text with the code")
        check(full.headers is not None and "subject" in full.headers, "get(headers=True) has the headers")

        listed = [m.id for m in mf.messages.list(to=to, limit=10)]
        check(message.id in listed, "list(to=...) finds the email")

        raw = mf.messages.raw(message.id)
        check(code.encode() in raw, "raw() contains the code")

        mf.messages.delete(message.id)
        with pytest.raises(NotFoundError):
            mf.messages.get(message.id)


LIVE_WEBHOOK_URL = "https://example.com/mailfetch-sdk-live-test"


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_webhook_lifecycle(kind: str) -> None:
    """No email. Skips if the account already has a webhook (Free plan: one); deletes only the one it created."""
    key = load(["MAILFETCH_KEY"])["MAILFETCH_KEY"]
    with asyncio.Runner() as runner, make_client(kind, runner, key, "https://api.mailfetch.dev") as mf:
        if mf.webhooks.list():
            pytest.skip("the account already has a webhook; this test never touches it")
        to = mf.new_address("sdk-webhook")
        created = mf.webhooks.create(LIVE_WEBHOOK_URL, filter_to=to)
        try:
            check(created.secret.startswith("whsec_"), "create() returns the secret")
            check(created.secret not in repr(created), "the secret is not in repr()")
            check(created.filter_to == to and created.active, "create() returns the filter, active")
            check(created.id in [w.id for w in mf.webhooks.list()], "list() has the new webhook")
            delivery = mf.webhooks.test(created.id)
            check(delivery.test and delivery.webhook_id == created.id, "test() returns a test delivery")
            listed = [d.id for d in mf.webhooks.deliveries(created.id, limit=10)]
            check(delivery.id in listed, "deliveries() has the test delivery")
        finally:
            mf.webhooks.delete(created.id)
        check(created.id not in [w.id for w in mf.webhooks.list()], "delete() removed it")


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_stream_one_real_email(kind: str) -> None:
    """One email per client kind: it arrives through the stream, which is open before the email is sent."""
    key = load(["MAILFETCH_KEY"])["MAILFETCH_KEY"]
    smtp = load(SMTP_NAMES)
    code = f"{secrets.randbelow(10**6):06d}"
    with asyncio.Runner() as runner, make_client(kind, runner, key, "https://api.mailfetch.dev") as mf:
        to = mf.new_address("sdk-stream")
        with mf.stream(to=to, timeout=90) as events:
            send_email(smtp, to, f"MailFetch SDK stream test {code}", f"Your verification code is {code}.")
            message = next(events)
        check(message.code == code, "the stream delivered the email with the code")
        check(message.to == to and message.text is None, "a stream message is the list form")
        mf.messages.delete(message.id)


def test_readme_quickstart(monkeypatch: pytest.MonkeyPatch) -> None:
    """The README quickstart, run as it is; its sign_up(to) sends one real email."""
    key = load(["MAILFETCH_KEY"])["MAILFETCH_KEY"]
    smtp = load(SMTP_NAMES)
    monkeypatch.setenv("MAILFETCH_KEY", key)
    code = f"{secrets.randbelow(10**6):06d}"
    sent: list[str] = []

    def sign_up(to: str) -> None:
        sent.append(to)
        send_email(smtp, to, f"MailFetch SDK README test {code}", f"Your verification code is {code}.")

    printed: list[tuple[object, ...]] = []
    namespace = {"sign_up": sign_up, "print": lambda *values: printed.append(values)}
    exec(compile(quickstart(), "README.md quickstart", "exec"), namespace)
    check(len(sent) == 1, "the quickstart sent one email")
    check(namespace["msg"].code == code, "the quickstart received the email with the code")
    check(len(printed) == 1 and printed[0][1] == code, "the quickstart printed the code")
