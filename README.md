# PgGateway

PgGateway is a PostgreSQL wire-protocol-compatible proxy written in Rust that provides connection pooling, intelligent read/write query routing, replica load balancing, health checks, automatic failover, per-user/database rate limiting, and session SET tracking.

> ## 🚧 Work in Progress - PgGateway is not yet ready for production use.

## Features

| Feature | Status |
|---|---|
| **Connection pooling**: `session`, `transaction` and `statement` modes (PgBouncer semantics) | ✅ |
| **Multiple databases**: many logical databases / upstream clusters from one gateway | ✅ |
| **Read/write split**: certainly-read-only statements go to a replica, everything else to the primary | ✅ |
| **Load balancing**: reads go to the replica running the fewest queries | ✅ |
| **Replica health checks and failover**: 1s probes, down replicas skipped, in-flight reads retried | ✅ |
| **SET tracking**: client `SET`s follow the client across pooled connections | ✅ |
| **Rate limiting / traffic control**: per user × database, plus traffic classes | ✅ |
| **Admin console**: PgBouncer-style `SHOW` commands on a virtual database | ✅ |
| **Query blocking**: deny or allow SQL by policy | planned |
| **Prepared statements across route changes**: re-prepare on another connection | planned |

## Install

### Docker

Multi-arch images (amd64, arm64) are published to [GitHub Container Registry](https://github.com/ats1999/PgGateway/pkgs/container/pg-gateway):

```bash
docker pull ghcr.io/ats1999/pg-gateway:latest   # latest release
docker pull ghcr.io/ats1999/pg-gateway:main     # latest commit on main that passed e2e
```

The image reads its config from `/etc/pg-gateway/config.hcl` and exposes port `6432`. Listen on all interfaces inside the container (`listen = "0.0.0.0:6432"`):

```bash
docker run --rm -p 6432:6432 \
  -v "$PWD/pg-gateway.hcl:/etc/pg-gateway/config.hcl:ro" \
  ghcr.io/ats1999/pg-gateway:latest
```

### Binaries

Each [GitHub Release](https://github.com/ats1999/PgGateway/releases) has `pg-gateway` binaries for Linux (x86_64 and arm64, glibc and static musl) and macOS (Intel and Apple Silicon), with `SHA256SUMS`:

```bash
tar -xzf pg-gateway-v0.1.0-x86_64-unknown-linux-musl.tar.gz
PG_GATEWAY_CONFIG=pg-gateway.hcl ./pg-gateway-v0.1.0-x86_64-unknown-linux-musl/pg-gateway
```

### From source

```bash
PG_GATEWAY_CONFIG=pg-gateway.example.hcl cargo run --release -p pg-gateway   # listens on 127.0.0.1:6432
```

## Configuration (HCL)

Set `PG_GATEWAY_CONFIG` to an HCL file, or rely on defaults (listen `127.0.0.1:6432`, database `postgres` → `127.0.0.1:5432`). Annotated example: [`pg-gateway.example.hcl`](pg-gateway.example.hcl); full reference: **[docs/configuration.md](docs/configuration.md)**.

```hcl
listen = "127.0.0.1:6432"

pool_defaults = {
  pool_size = 100
}

databases = {
  app = {
    dbname   = "app"                                   # real upstream database name
    primary  = { host = "10.0.0.10", port = 5432 }
    replicas = [{ host = "10.0.0.11" }, { host = "10.0.0.12" }]

    pool_config = {
      pool_mode          = "transaction"               # session | transaction | statement
      pool_size          = 50
      min_pool_size      = 2
      max_db_connections = 200
      query_rate_limit   = 200                         # queries/s per user on this database
    }

    userlist = [{ name = "app", password = "secret" }]
  }
}
```

- **Merge order** for pool settings: `pool_defaults` → database `pool_config` → `primary.pool_config` / `replicas[i].pool_config` → `userlist[].pool_config`. `SHOW POOL_CONFIG` on the admin database shows the winning value and layer for every setting.
- Client startup **`database`** must match a key under `databases`. If **`userlist`** is non-empty, only listed users may connect.

### Pool modes

- **`session`** (default): the server connection stays with one client for its whole session, then is reset and returned to the pool.
- **`transaction`**: a server connection only for the current transaction (or single autocommit statement), released on `ReadyForQuery` idle.
- **`statement`**: released after every completed query. Transaction blocks are not allowed (as in PgBouncer): a client whose statement leaves a transaction open is disconnected with `transaction blocks not allowed in statement pooling mode`.

#### SET tracking

In `transaction` and `statement` mode PgGateway tracks supported session settings per client. It tokenizes simple-query SQL itself, then records a change only after PostgreSQL accepts it and returns to an idle `ReadyForQuery`. Before the client's next work runs on a connection, PgGateway prefers one with matching settings or applies the needed `SET`/`RESET` commands. PostgreSQL still parses and executes the original query normally; its `ParameterStatus` messages are not used to discover arbitrary setting changes. In `session` mode tracking is unnecessary because the client keeps one upstream connection.

These forms are tracked when each is sent as **one simple-query statement**, outside a transaction block, and succeeds:

- `SET application_name = 'api';`
- `SET work_mem TO '16MB';`
- `SET work_mem TO DEFAULT;` and `RESET work_mem;`
- `RESET ALL;` and `DISCARD ALL;`
- `SET TIME ZONE 'UTC';`, `SET NAMES 'UTF8';`, and `SET SCHEMA app;`

Ordinary GUC names are supported, including custom dotted names such as `SET my_extension.option = 'value';`.

These cases are **not followed**:

- `SET LOCAL work_mem = '16MB';` is ignored because it expires with its transaction.
- `SET application_name = 'api'; SELECT 1;` sent as one multi-statement query is untracked.
- A `SET` inside `BEGIN`/`COMMIT` is untracked.
- A `SET` sent through the extended protocol (for example, as a prepared statement) is untracked.
- `SELECT set_config('application_name', 'api', false);`, `SET ROLE app;`, `SET SESSION AUTHORIZATION app;`, `SET TRANSACTION ...`, and `SET CONSTRAINTS ...` are untracked.

When a change is untracked, PgGateway marks that upstream connection's state unknown and runs `DISCARD ALL` before returning it to the pool. That prevents the state from leaking to another client, but the setting will not follow this client to its next upstream connection. Details: [SET tracking](docs/configuration.md#set-tracking).

### Read/write split

On for every database with replicas (which must use `transaction` or `statement` mode; there is nothing to configure). A statement outside a transaction goes to a replica only if it is certainly read-only: one `SELECT` / `WITH` / `VALUES` / `TABLE` statement with no writes, no `SELECT … INTO`, no row locks (`FOR UPDATE/SHARE`) and no call to a function with side effects (`nextval`, `pg_advisory_lock`, …). Everything else (DML, DDL, transactions, `SET`/`SHOW`, `COPY`, `CALL`, `DO`, `EXPLAIN`, …) goes to the primary. The gateway does not track read-after-write.

Force a read to the primary with a comment hint (for user functions that write):

```sql
/* pg_gateway:primary */ SELECT my_function_that_writes();
```

Replicas are probed every second; a down replica is skipped, and a read whose replica dies before answering is retried on another replica or the primary. Details: [Read/write split](docs/configuration.md#readwrite-split).

### Rate limiting and traffic control

`query_rate_limit` / `query_rate_burst` per user × database, and `traffic_classes` (rate and `max_active_queries`) matched by user, database, application name or a `/* pg_gateway:class=<name> */` comment, with a `shadow` mode that only counts. Over a limit, work waits up to `query_wait_timeout_seconds`, then gets a non-fatal `ERROR 53400`. Limits are per gateway process. Details: [Rate limiting](docs/configuration.md#rate-limiting-and-traffic-control).

## Admin console

Connect to the virtual database **`pg_gateway`** (override with `admin_database`):

```bash
psql "host=127.0.0.1 port=6432 user=postgres dbname=pg_gateway" -c "SHOW POOLS"
```

`SHOW POOLS`, `CLIENTS`, `DATABASES`, `POOL_CONFIG`, `REPLICAS`, `TRAFFIC`, `VERSION`, plus `SELECT` over the same tables. Reference: **[docs/admin-console.md](docs/admin-console.md)**; PgBouncer comparison: **[docs/pgbouncer-admin-comparison.md](docs/pgbouncer-admin-comparison.md)**.

## Library

```rust
use pg_gateway::{Gateway, GatewayConfig};

let config = GatewayConfig::from_hcl_file("pg-gateway.hcl")?;
let gateway = Gateway::new(config)?;
gateway.run().await?;
```

## Development

Crates:

- **`pg-protocol`**: wire framing, startup/SSL negotiation, typed client/server streams, relay.
- **`pg-gateway`**: the gateway (pooling, routing, traffic control, admin console).

```bash
cargo test -p pg-protocol && cargo test -p pg-gateway --lib     # unit
cargo test -p pg-gateway --test config_hcl                      # config parsing/layering
docker build -t pg-gateway:latest -f docker/Dockerfile .        # required before e2e
cargo test -p pg-gateway --test e2e                             # e2e: real Postgres + gateway in Docker
PG_GATEWAY_LOG_FILE=gateway.log RUST_LOG=debug cargo run -p pg-gateway   # debug logging
```

E2E tests run the real gateway image against real Postgres containers; `PG_E2E_POSTGRES_TAG=17-alpine` picks the Postgres version (default `11-alpine`).

CI (`.github/workflows/`): unit + e2e on every push/PR, e2e on Postgres 11/13/15/16/17, a nightly flaky-test hunt, coverage, the Docker image on `main` and tags, and release binaries on `v*` tags. To release: bump `version` in `Cargo.toml`, then push a matching tag (`v0.1.0`).

### Debugging

Build with `cargo build -p pg-gateway`, install the **CodeLLDB** extension in VS Code / Cursor, set breakpoints and launch **Debug pg-gateway** (or run `rust-lldb target/debug/pg-gateway`).

## License

MIT, see [LICENSE](LICENSE).
