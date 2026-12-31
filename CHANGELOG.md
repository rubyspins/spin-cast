# Changelog

## Unreleased

- Needs Ruby 3.4 or later. Ruby 3.2 has reached the end of its life, and 3.3 does in March 2027.

## 0.1.3 - 2026-12-31

- The gem's files have no `# frozen_string_literal: true`: run Ruby with `--enable-frozen-string-literal` to freeze string literals, as Spinel does.

## 0.1.2 - 2026-12-28

- The code is formatted with [spin-lint](https://github.com/rubyspins/spin-lint). The gem's behavior does not change.

## 0.1.1 - 2026-12-26

- Document opening SQLite with `journal_mode: "wal", busy_timeout: 5000` (including the listener) and how to handle `Spinoff::DatabaseBusy` in after-commit hooks (`spin-turbo`).
- Update `examples/`, test harnesses, and `bench/measure.rb` to open SQLite in WAL mode with `busy_timeout: 5000`, and add `test/checks/sqlite_busy.rb` verifying 300 broadcasts with zero refusals under a competing writer on CRuby and natively.

## 0.1.0

- Initial release: cross-process broadcasts over SQLite and PostgreSQL via Spinoff and `Road.broadcast`.
- `SpinCast.install`, `SpinCast.broadcast`, `SpinCast.prune`, `SpinCast.listen` (for `Road::Server#every`), `SpinCast::Listener`, and `SpinCast::Puma` (CRuby per-worker thread listener).
- Out-of-order PostgreSQL commit handling by waiting for the ids passed over, poison-row skipping, periodic old-row cleanup, and 64 KiB payload validation.
