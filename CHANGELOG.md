# Changelog

## 0.1.1 (2026-12-21)

Fixes of `stream()`, in both clients:

- A message that cannot be read no longer takes other messages with it or blocks the stream: the others are
  returned, and then `MailFetchError` is raised once (of several unreadable messages, for the first one).
- `next()` keeps to its timeout also while it reads the messages missed during a lost connection.
- After a pause between two `next()` calls, the stream tries to reconnect before it gives up.
- A short timeout no longer uses up the reconnects allowed after a 429 without trying them.
- `MailFetch`: closing a stream connection could, rarely, also cut the next request of the client.
- `AsyncMailFetch`: after a cancelled `anext()` the stream no longer goes on with a connection that was not ready.

README: `tag=` and `filter_to=` match the exact tag; a missing key raises `MailFetchError`, not
`AuthenticationError`.

## 0.1.0 (2026-12-20)

First release.

- `MailFetch` (requests) and `AsyncMailFetch` (aiohttp, extra `async`) with the same methods, parameters and errors.
- `new_address()`, `wait()` with `after=` and `since=` and timeouts longer than 60 seconds.
- Messages (list, get, raw email, attachments, delete), claimed addresses, account and domains.
- Webhooks: create, list, delete, enable, test, deliveries, retry; `verify_webhook()` and `parse_webhook()`.
- `stream()`: new messages over one connection, reconnecting without losing or repeating messages.
- Retries of rate limits, cut connections and server errors where a request may safely be sent again.
