# spin-cast

Cross-process broadcasts over SQLite or PostgreSQL for [Spin Road](https://github.com/rubyspins/spin-road) apps, using [Spinoff](https://github.com/rubyspins/spinoff). Runs on CRuby and compiles to a native binary with [Spinel](https://github.com/rubyspins/spinel).

No Redis, no broker process, no raw SQL. A broadcast is one row inserted through Spinoff, so it commits with your transaction and sends nothing on rollback.

## What it reaches

- **Separate job workers** (`SpinJobs::Worker` or any separate process) → open pages on a `Road::Server`.
- **Puma workers** → open pages on every other worker process.
- **Multiple servers** sharing one PostgreSQL database → open pages on every server.

## Install

In `Gemfile`:

```ruby
gem "spin-cast"
```

In `spin.toml`:

```toml
[dependencies]
spin-cast = { git = "https://github.com/rubyspins/spin-cast.git" }
```

## Quickstart

Create the `spin_cast_messages` table once (idempotent):

```ruby
require "spinoff"
require "spin_cast"

SpinCast.install(db)
```

Broadcast from a route or a separate job worker (inside or outside a transaction):

```ruby
db.transaction do
  id = db[:items].insert(title: "New item")
  SpinCast.broadcast(db, "items", "created:#{id}")
end
```

Deliver on a `Road::Server` — one listener in the server's jobs process (`server.every`), forwarding to every worker via `Road.broadcast`. On SQLite, open every connection — including the listener's — with WAL mode and a busy timeout so concurrent writes do not refuse broadcasts:

```ruby
server = Road::Server.from_env(App.handler)
SpinCast.listen(server, interval: 0.05) do
  Spinoff.sqlite(DB_PATH, journal_mode: "wal", busy_timeout: 5000)
end
server.run
```

Under Puma (CRuby) with `workers 1` or more — one listener thread per worker, with its own connection, stopped at shutdown:

```ruby
# config/puma.rb
require "spin_cast/puma"
SpinCast::Puma.configure(self, interval: 0.05) { Spinoff.postgres(ENV.fetch("DATABASE_URL")) }
```

With `workers 0` Puma skips those hooks: call `SpinCast::Puma.start { ... }` when the app boots.

With `spin-turbo` (0.2+):

```ruby
SpinTurbo.publisher = ->(channel, element) { SpinCast.broadcast(db, channel, element) }
```

When a broadcast runs **after** the commit (for example from a Spinoff `after_create_commit` hook), a `Spinoff::DatabaseBusy` leaves the row saved while failing the request. Prefer broadcasting inside the transaction so both commit or roll back together, or rescue `Spinoff::DatabaseBusy` in the publisher (logging a warning so the request still succeeds).

See [examples/turbo_server.rb](examples/turbo_server.rb) and [examples/turbo_worker.rb](examples/turbo_worker.rb) for a complete runnable app.

## Delay and cost

Measured on macOS arm64 (Ruby 4.0.10, Spinel `7783a8c658`, Road 0.13.0, Spinoff 0.14.0, SQLite with `journal_mode: "wal", busy_timeout: 5000`, PostgreSQL 16 over loopback) at the default 50 ms poll interval (`20` queries/sec per listener):

| Metric | SQLite (WAL) | PostgreSQL |
| --- | --- | --- |
| Delivery delay (median / p95, CRuby) | 30.8 ms / 54.8 ms | 31.1 ms / 55.2 ms |
| Delivery delay (median / p95, native) | 29.8 ms / 52.4 ms | 37.3 ms / 58.6 ms |
| Idle poll cost (median / at 20 qps) | 6.0 µs (`0.12 ms/s`) | 461 µs (`9.2 ms/s`) |
| One broadcast, standalone (median / p95) | 35 µs / 57 µs | 1.04 ms / 2.86 ms |
| One broadcast, inside existing tx (median / p95) | 9 µs / 12 µs | 0.70 ms / 9.60 ms |
| One broadcast, SQLite with saturated writer | 33 µs / 83 µs* | — |

\* Under a separate process saturating SQLite in WAL mode with `busy_timeout: 5000`, 0 of 300 broadcasts raised `Spinoff::DatabaseBusy` on macOS (tail max 1.70 s), though a tight native writer loop can still starve SQLite's polling busy timeout on a slower host. Adding `write_lock: :file` (and `synchronous: "normal"`) serializes writers fairly across processes: 0 of 300 refused with median 75 µs, p95 1.01 ms, max 4.68 ms. Without `busy_timeout`, Spinoff defaults to `0` and heavy concurrent writes refuse inserts immediately.

## Guarantees and limits

- **Exact-once per connected page.** The sender never calls `Road.broadcast` itself, and a `Road::Server` runs one listener for the whole server.
- **SQLite concurrency.** Open every SQLite connection (senders and listener) with `journal_mode: "wal", busy_timeout: 5000`. Add `write_lock: :file` (or `Spinoff::Connections`) to keep worst-case tail waits in the low milliseconds under continuous cross-process write saturation.
- **PostgreSQL out-of-order commits.** The listener waits `gap_window:` seconds (default 30 s) for ids it passed over, up to 1,000 of them, so a slower transaction's message still arrives, once. One that commits later than that is missed.
- **No replay.** A starting or restarting listener begins at the newest existing row. Use `refresh_on_reconnect: true` in `spin-turbo` to catch up after a disconnect.
- **Errors.** When the database is down or has no table yet, the listener warns once and keeps trying.
- **Size limit.** Messages are checked at send time against `Road::Broadcast::MAX` (64 KiB on Road 0.13). Invalid or oversized rows inserted directly into the table are logged and skipped without stopping later rows.
- **Cleanup.** The listener prunes rows older than `retain:` seconds (default 300 s) every `prune_every:` seconds (default 30 s).
- **SQLite is single-host.** Multiple servers require PostgreSQL.
- **Best-effort delivery.** No persistence across disconnects, no presence, no job queue.

## Verify

```sh
SPINEL_ROOT=/path/to/spinel \
  SPIN_CAST_PG_URL=postgres://postgres:postgres@127.0.0.1:5432/spin_cast_test \
  ./bin/verify
```

## License

MIT
