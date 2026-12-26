# Contributing

Run verification with the Spinel revision that Road pins (`road` in `.spinel-version`):

```sh
SPINEL_ROOT=/path/to/spinel ./bin/verify
```

Include PostgreSQL checks by setting `SPIN_CAST_PG_URL`:

```sh
SPINEL_ROOT=/path/to/spinel SPIN_CAST_PG_URL=postgres://postgres:postgres@127.0.0.1:5432/spin_cast_test ./bin/verify
```

Delete `build/` before switching compilers (`bin/verify` does this automatically).

## Conventions

- Keep `lib/spin_cast.rb` free of `Thread` and `Mutex` so native Spinel builds link the single-threaded runtime. Put CRuby/Puma threading helpers in `lib/spin_cast/puma.rb`.
- Use Spinoff datasets and schema builders — no raw SQL.
- Keep `sig/spin_cast.rbs` in sync with `lib/spin_cast.rb`.
- Keep `spin.toml` and `lib/spin_cast/version.rb` versions matching.
