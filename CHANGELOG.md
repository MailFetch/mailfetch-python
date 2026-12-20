# Changelog

## 0.1.0 (2026-12-20)

First release.

- `MailFetch` (requests) and `AsyncMailFetch` (aiohttp, extra `async`) with the same methods, parameters and errors.
- `new_address()`, `wait()` with `after=` and `since=` and timeouts longer than 60 seconds.
- Messages (list, get, raw email, attachments, delete), claimed addresses, account and domains.
- Webhooks: create, list, delete, enable, test, deliveries, retry; `verify_webhook()` and `parse_webhook()`.
- `stream()`: new messages over one connection, reconnecting without losing or repeating messages.
- Retries of rate limits, cut connections and server errors where a request may safely be sent again.
