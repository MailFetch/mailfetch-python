# mailfetch

The official Python SDK for [MailFetch](https://mailfetch.dev), an email testing API: give your app a fresh address,
let it send the email, and read the code or the link from it in your test.

```bash
pip install mailfetch            # sync client (requests)
pip install "mailfetch[async]"   # also the async client (aiohttp)
```

Python 3.11 or newer.

## The API key

Create a key in the [dashboard](https://app.mailfetch.dev). The SDK reads it from the environment variable
`MAILFETCH_KEY`, or you pass it as `MailFetch(api_key=...)`. Keep it out of your code and your repository.

```bash
export MAILFETCH_KEY="<your key>"
```

## Quickstart

<!-- quickstart: the live tests run this block with a real sign_up() -->
```python
from mailfetch import MailFetch

with MailFetch() as mf:
    to = mf.new_address("signup")  # for example signup-x7k2m9qa.kd34@pluh.app
    sign_up(to)  # your app sends the email
    msg = mf.wait(to, timeout=60)  # WaitTimeout if nothing arrives within 60 s
    print(msg.subject, msg.code, msg.link)
```

`new_address()` needs no API call to work: any tag before your account code receives mail. It uses the first mail
domain of your account, so your addresses can end differently from the `kd34@pluh.app` in these examples.

`msg.code` is the best guess of a verification code (`codes[0]`, also when its confidence is low; see `msg.codes`),
`msg.link` the likely action link (`links[0]`). Both are `None` when the email has none.

If no email comes before the timeout, `wait()` raises `WaitTimeout`, with the address and the seconds in its text.
`timeout` may be longer than 60 seconds. A cut connection or a short server error on the way is retried until the
timeout.

## With pytest

```python
import pytest

from mailfetch import MailFetch


@pytest.fixture(scope="session")
def mf():
    with MailFetch() as client:
        yield client


def test_sign_up_sends_a_code(mf, app):  # app: your own fixture that drives the application
    to = mf.new_address("signup")
    app.sign_up(email=to)
    msg = mf.wait(to, timeout=60)
    assert msg.code is not None
    app.confirm(email=to, code=msg.code)
```

## One address, two emails

`wait()` returns the newest matching email received in the last two minutes, so a second `wait()` on the same address
could return the first email again. Pass the previous message as `after`:

```python
to = mf.new_address("reset")
app.sign_up(email=to)
welcome = mf.wait(to, timeout=60)

app.request_password_reset(email=to)
reset = mf.wait(to, after=welcome, timeout=60)  # only emails received after the first one
assert reset.link is not None
```

`since=` (a timezone-aware `datetime`) does the same with a time of your choice.

## Following new emails with a stream

One email: open the stream, let the app send, take the next message.

```python
with mf.stream(to=to) as events:  # connected: an email sent from here on is not missed
    app.sign_up(email=to)
    msg = next(events)  # WaitTimeout after 60 s without a new email (timeout=None: no limit)
```

Several emails: loop, and end the loop on your own condition.

```python
with mf.stream(tag="digest") as events:
    app.send_daily_digests(users=3)
    received = []
    for msg in events:  # reconnects by itself after a cut connection
        received.append(msg)
        if len(received) == 3:
            break
```

Messages from a stream or from `mf.messages.list()` have no `text` and `html`; `mf.messages.get(msg.id)` returns the
full message.

`tag=` matches the exact tag: `tag="digest"` gets the emails to `digest.kd34@pluh.app`. An address from
`new_address("digest")` has a random part in its tag (`digest-x7k2m9qa`), so its emails do not match: follow such an
address with `to=`.

Leave the `with` block to free the connection: the number of open streams is limited. A `break` or a `WaitTimeout`
inside the block does not close the stream, and you can go on reading from it.

## Async, with Playwright

```python
import asyncio

from playwright.async_api import async_playwright

from mailfetch import AsyncMailFetch


async def main() -> None:
    async with AsyncMailFetch() as mf, async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        to = await mf.new_address("signup")
        await page.goto("http://localhost:8000/sign-up")
        await page.fill("input[name=email]", to)
        await page.click("button[type=submit]")
        msg = await mf.wait(to, timeout=60)
        await page.goto(msg.link)
        await browser.close()


asyncio.run(main())
```

`AsyncMailFetch` has the same methods, parameters and errors as `MailFetch`; `messages.list()` and the stream are
used with `async for` and `async with`.

## Webhooks

Create a webhook once and keep its secret: it is shown only in this answer.

```python
created = mf.webhooks.create("https://example.com/mailfetch-webhook", filter_to="signup")
secret = created.secret  # whsec_...: store it in your settings now; repr(created) does not show it
```

`filter_to` is an exact tag or an exact address. `"signup"` matches `signup.kd34@pluh.app`, but not an address from
`new_address("signup")`, which has a random part: pass that full address instead.

Check every request before you trust it. `parse_webhook` verifies the `MailFetch-Signature` header against the raw
body and returns the event; a wrong or old signature raises `WebhookSignatureError`.

```python
import os

from flask import Flask, request

from mailfetch import WebhookSignatureError, parse_webhook

app = Flask(__name__)
SECRET = os.environ["MAILFETCH_WEBHOOK_SECRET"]


@app.post("/mailfetch-webhook")
def mailfetch_webhook():
    signature = request.headers.get("MailFetch-Signature", "")
    try:
        event = parse_webhook(request.get_data(), signature, SECRET)  # the raw body, as bytes
    except WebhookSignatureError:
        return "", 401
    print(event.data.to, event.data.code, event.test)
    return "", 204
```

`verify_webhook(body, signature, secret)` returns only `True` or `False`. The same delivery can arrive more than
once: the header `MailFetch-Delivery` is the same on every attempt.

## Errors

Every error is a `mailfetch.MailFetchError`; no exception of `requests` or `aiohttp` reaches your code.

| Error | When |
|---|---|
| `AuthenticationError` | 401: the API key is wrong or revoked |
| `LimitReachedError` | 402: no more claimed addresses or webhooks on your plan |
| `PermissionDeniedError` | 403: the account is suspended |
| `NotFoundError` | 404: no such message, address, attachment or webhook |
| `ConflictError` | 409: the address is held by another account |
| `ValidationError` | 422: a parameter is not valid; the message names it |
| `RateLimitError` | 429: too many requests; `retry_after` in seconds |
| `APIError` | any other answer of the API; the base class of the ones above |
| `MailFetchConnectionError` | the API could not be reached, or the connection was cut |
| `WaitTimeout` | no email before the timeout of `wait()` or of the stream |

Without a key `MailFetch()` raises `MailFetchError` before any request.

The SDK retries a 429 after `retry_after`. After a cut connection or a server error it sends a request again only when
that is safe: reading, deleting, claiming an address, enabling a webhook and sending a test event; at most three
attempts. Creating a webhook and retrying a delivery are never sent twice.

## Limits

On the Free plan an account receives 100 emails a day and 1,000 a month, makes 5 requests per second, and has one
webhook and two open streams. Messages are kept for 3 days. See [Limits](https://mailfetch.dev/docs/limits) for all
plans, and the [API docs](https://mailfetch.dev/docs) for every endpoint.

## Help

Questions and bugs: [GitHub issues](https://github.com/MailFetch/mailfetch-python/issues) or support@mailfetch.dev.
Never post your API key or webhook secret.

MIT License.
