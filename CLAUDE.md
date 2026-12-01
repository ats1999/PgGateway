# CLAUDE.md — PgGateway

PostgreSQL-aware proxy (PgBouncer-style connection pooler with read/write split; more planned:
rate limiting, query blocking). Clients speak the Postgres wire protocol to the gateway; the
gateway pools upstream connections per instance (primary and each replica).
**Work in progress.** If a database has replicas, read-only statements outside a transaction go
to the replica with the fewest active queries (`read_routing.rs`); everything else goes to the
primary. No read-after-write tracking; databases with replicas must use transaction/statement mode.

## Layout

```
crates/pg-protocol/         wire protocol only: framing, startup/SSL/GSS negotiation, typed streams, relay
crates/pg-gateway/src/
  main.rs                   binary: tracing setup (RUST_LOG, PG_GATEWAY_LOG_FILE), load config, run
  gateway.rs                accept loop + per-client session: login, checkout, relay, timeouts, release
  pool/                     PoolManager, per-(user, database, upstream) pools, checkout/release, maintenance
  connection/               client side (startup, password check) and server side (login: trust/cleartext/md5/SCRAM, connect_query)
  config.rs                 HCL config model, validation, userlist, upstream lookup
  pool_config.rs            PoolSettings, layered merge, provenance (which layer won), resolved values
  statement_detector.rs     transaction/statement detection used by transaction & statement modes
  read_routing.rs           read/write split: SQL classifier, prepared-statement pinning, replica order
  health.rs                 replica health checks (1s probe), dead idle-connection detection, in-flight read failover rules
  session_settings.rs       SET tracking: classify SET/RESET, per-client tracker, transition SQL
  traffic.rs                rate limits (per user × db) and traffic classes: token bucket, active slots, class matching
  admin/                    virtual admin DB (`pg_gateway`): SQLite-backed store, SHOW → SELECT mapping, wire output
docs/                       configuration.md, admin-console.md, pgbouncer-admin-comparison.md
pg-gateway.example.hcl      annotated example config
docker/Dockerfile           runtime image (pg-gateway:latest) — also what the e2e tests run
todo.md                     roadmap / open design notes (git-ignored)
```

## Commands

```bash
cargo build -p pg-gateway
PG_GATEWAY_CONFIG=pg-gateway.example.hcl cargo run -p pg-gateway     # listens on 127.0.0.1:6432
psql "host=127.0.0.1 port=6432 user=postgres dbname=pg_gateway" -c "SHOW POOLS"   # admin console

cargo test -p pg-protocol && cargo test -p pg-gateway --lib           # unit
cargo test -p pg-gateway --test config_hcl                            # config parsing/layering
docker build -t pg-gateway:latest -f docker/Dockerfile .              # REQUIRED before e2e
cargo test -p pg-gateway --test e2e -- --nocapture                    # e2e (Docker: real Postgres + gateway)
```

CI (`.github/workflows/`):
- `e2e.yml` — unit job, then image build + e2e (push/PR to main).
- `postgres-matrix.yml` — e2e on Postgres 11/13/15/16/17 (main, weekly). Locally:
  `PG_E2E_POSTGRES_TAG=17-alpine cargo test -p pg-gateway --test e2e`.
- `flaky-test-hunt.yml` — e2e ×N, parallel and serial (nightly, or manual with iterations/filter).
- `coverage.yml` — cargo-llvm-cov over unit + config tests (e2e runs in Docker, not covered).
- `docker-publish.yml` — multi-arch image `ghcr.io/ats1999/pg-gateway`: `:main` after e2e passes on main, semver tags on `v*`.
- `release.yml` — tag `v*` (must equal the workspace version): Linux gnu/musl and macOS binaries
  + SHA256SUMS on a GitHub Release.

## Tests

**Read `.claude/skills/writing-tests/SKILL.md` before writing or changing any test.** In short:

- Tests must be **deterministic**: poll an observable condition with a deadline, never sleep and
  then assert; fixed seeds for any "random" order.
- **E2E mocks nothing**: real `pg-gateway:latest` image, real Postgres container, real
  `tokio-postgres` client, behaviour configured only through HCL. The in-process `MockPg` is for
  unit tests only.
- Every `pool_config` option needs an e2e test proving its runtime effect, not just a parse test.
- E2E harness: `crates/pg-gateway/tests/e2e/setup/` (`runner::run` gives each test its own
  network, Postgres and gateway; logs land in `test-logs/<test>/` on failure). Model new tests on
  `tests/e2e/pool_mode.rs`.

## Configuration model

HCL file from `PG_GATEWAY_CONFIG`. Reference: `docs/configuration.md`.

- Pool settings merge, later wins:
  `built-in default → pool_defaults → databases.<db>.pool_config → primary/replicas[i].pool_config → userlist[user].pool_config`.
  `SHOW POOL_CONFIG` on the admin DB shows the winning value and layer.
- `max_db_connections` / `max_db_client_connections` are database-wide
  (`DATABASE_SCOPED_SETTINGS`): allowed only in `pool_defaults` or a database's `pool_config`;
  validation rejects them at instance/user level.
- `*_seconds` timeouts: unset inherits, `0` disables, unset everywhere = disabled
  (PgBouncer semantics). Empty `connect_query` / `server_check_query` = disabled.
- `PoolSettings` is `deny_unknown_fields`: typos fail config load. `reserve_pool_size` is
  intentionally rejected.
- `dbname` = real upstream database name; the map key is the logical name clients use.
- Gateway-initiated logins (warm-up, `min_pool_size`) use the `userlist` password.

### Adding or changing a pool setting — touch all of these

1. `PoolSettings` field (+ doc comment) in `pool_config.rs`, and its resolved form in
   `ResolvedPoolSettings` / `resolve()`.
2. `set_fields()` and `builtin_default()` so provenance and `SHOW POOL_CONFIG` include it
   (unit test `every_field_has_a_source_row` enforces this).
3. `DATABASE_SCOPED_SETTINGS` if it is database-wide.
4. The runtime code that honours it (`pool/`, `gateway.rs`, `connection/`).
5. `docs/configuration.md` and `pg-gateway.example.hcl`.
6. Tests: unit edge cases, `config_hcl.rs` validation, and an e2e test of the effect.

## Behaviour to keep in mind

- **Pool modes** (`should_release_upstream` in `gateway.rs`): `session` pins the server
  connection for the client's lifetime and runs `server_reset_query` on release; `transaction`
  releases on `ReadyForQuery` idle; `statement` releases after every completed query and, like
  PgBouncer, disconnects a client whose statement leaves a transaction open
  (`rejects_transaction_block`). A connection released while still inside a transaction is
  closed, not pooled.
- Rate limits / traffic classes (`traffic.rs`): checked when new work starts outside a transaction
  (`admit_unit` / `reject_unit` in `gateway.rs`; before checkout in transaction mode). Over the
  limit: wait up to `query_wait_timeout`, then non-fatal `ERROR 53400`. Per gateway process.
- SET tracking (transaction/statement mode, `session_settings.rs`): client SETs are applied on
  every connection it gets; checkout prefers a connection with matching settings; untrackable
  state changes mark the connection unknown → `DISCARD ALL` on release.
- Reset runs only in session mode unless `server_reset_query_always = true`
  (`needs_server_reset`).
- Read routing is decided only when a transaction/statement-mode client has no server connection
  (`routed_checkout` in `gateway.rs`). Unknown → primary. Replica unreachable → next replica,
  then primary. Replicas marked down by the health probe (`health.rs`) are skipped; a routed simple
  query whose replica connection dies before any reply is retried elsewhere. E2E replicas are
  independent Postgres instances with
  `default_transaction_read_only = on` (`runner::run_with_replicas`), not streaming replicas.
- Background maintenance runs every `MAINTENANCE_INTERVAL` (1s): idle timeout, `max_idle`,
  `min_pool_size` warm-up, login backoff (`server_login_retry`).
- Admin console is a virtual database: `SHOW …` commands are mapped to SELECTs over an
  in-memory SQLite snapshot (`admin/store.rs`); simple query protocol only.
- Client admission: if a database's `userlist` is non-empty, only listed users with passwords
  may connect.

## Conventions

- Rust 2021, tokio, `anyhow` for errors in app/tests, `tracing` for logs (structured fields).
- Keep protocol concerns in `pg-protocol`; gateway policy in `pg-gateway`.
- Match PgBouncer semantics for options that share a name with PgBouncer; document any
  deliberate difference in `docs/`.
- Don't add test-only code paths in `src/` to make e2e tests easier — configure via HCL.
