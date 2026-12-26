# Changelog

## 0.1.0 (unreleased)

- Initial release: cross-process broadcasts over SQLite and PostgreSQL via Spinoff and `Road.broadcast`.
- `SpinCast.install`, `SpinCast.broadcast`, `SpinCast.prune`, `SpinCast.listen` (for `Road::Server#every`), `SpinCast::Listener`, and `SpinCast::Puma` (CRuby per-worker thread listener).
- Out-of-order PostgreSQL commit handling by waiting for the ids passed over, poison-row skipping, periodic old-row cleanup, and 64 KiB payload validation.
