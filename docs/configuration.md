# Gateway configuration (HCL)

PgGateway reads a single HashiCorp HCL file (path from `PG_GATEWAY_CONFIG`). Top-level keys:

| Key | Default | Description |
|-----|---------|-------------|
| `listen` | `127.0.0.1:6432` | Gateway listen address. |
| `admin_database` | `pg_gateway` | Virtual admin database name (see [admin-console.md](admin-console.md)). |
| `pool_defaults` | empty | Global pool/upstream defaults (lowest merge priority). |
| `databases` | one `postgres` entry | Logical databases clients connect to. |

## Logical database (`databases.<name>`)

```hcl
databases = {
  myapp = {
    primary = {
      host = "db-primary.example.com"
      port = 5432
      # Optional overrides for this upstream only (merged after database pool_config).
      pool_config = { server_connect_timeout_seconds = 10 }
    }

    replicas = [{
      host = "db-replica.example.com"
      port = 5432
      pool_config = { pool_size = 30 }   # Overrides for pools on this replica.
    }]

    pool_config = { pool_mode = "transaction", pool_size = 50 }

    userlist = [
      { name = "app", password = "…", pool_config = { pool_size = 20 } },
      { name = "report", password = "…", pool_config = { pool_size = 5 } },
    ]
  }
}
```

| Field | Required | Description |
|-------|----------|-------------|
| `dbname` | No | Actual database name on the primary and every replica (PgBouncer `dbname`). Clients connect with the logical name (the `databases` key); the gateway sends `dbname` upstream. Unset = the logical name. |
| `primary` | Yes | `host`, `port`, optional nested `pool_config`. |
| `replicas` | No | Same shape as `primary`. Each replica's `pool_config` applies to pools on that replica. When a database has replicas, reads are routed to them ([Read/write split](#readwrite-split)) and its `pool_mode` must be `transaction` or `statement` at every layer (config error otherwise). |
| `pool_config` | No | Settings for this logical database (every user, every instance). |
| `userlist` | Yes (to connect) | The only users that may connect; an empty userlist admits nobody. Every entry **must** have a `password` (config error otherwise) and may set `pool_config`. pg-gateway only supports password authentication: every client login, first or later, is checked against this password (md5 challenge) before a pooled connection is handed over, and every upstream login (`min_pool_size` warm-up, new connections, transaction/statement re-checkout) uses it, answering cleartext, md5 or SCRAM-SHA-256 (trust needs none). Client passwords are never passed through to Postgres. |

Client startup parameter **`database`** must match a key under `databases`. Traffic uses the **`primary`**, except reads routed to replicas.

## Config merge order

Every pool is identified by `(user, database, instance)`, where instance is the primary or one replica. Each setting is resolved by overlaying layers (**later wins**):

1. built-in default
2. `pool_defaults`
3. `databases.<db>.pool_config`
4. `databases.<db>.primary.pool_config` **or** `databases.<db>.replicas[i].pool_config` (whichever instance the pool talks to)
5. the `userlist` entry's `pool_config` for that user

The same chain is used everywhere a setting is read: when connecting, when checking out a connection, while relaying queries, and in the admin database. User-level settings apply on every instance. There is no per-user-per-replica layer.

**Database-wide settings** (`max_db_connections`, `max_db_client_connections`) describe the whole logical database, so they may only be set in `pool_defaults` or `databases.<db>.pool_config`. Setting them on an instance or a user is a config error rather than being silently ignored.

Validation also checks the merged result: a `min_pool_size` from one layer may not exceed a `pool_size` from another.

To see which layer supplied each effective value, query `SHOW POOL_CONFIG` on the admin database ([admin-console.md](admin-console.md)).

## `pool_config` / `pool_defaults` fields

PgBouncer names, with `_seconds` on durations. Unset fields inherit from the previous layer. For every timeout, `0` means disabled, and unset at every layer means disabled. Unknown keys are rejected, so a typo (or `reserve_pool_size`) fails at startup.

| Field | Default | Behaviour |
|-------|---------|-----------|
| `pool_size` (alias `max_connections`) | unlimited | Max upstream connections per pool. When the pool is full, clients **wait** for a connection (see `query_wait_timeout_seconds`). |
| `min_pool_size` | 0 | Keep at least this many upstream connections per pool. The background task (every 1s) opens them, also for `userlist` users before their first client connects. Counts idle and in-use connections. Logs in with the user's userlist password. |
| `max_idle` | unlimited | Max idle connections kept per pool; extra ones are closed on release. |
| `max_db_connections` | unlimited | *Database-wide.* Cap on upstream connections across every pool of the database. When reached, an idle connection of another pool in the same database is closed to make room (as PgBouncer does); otherwise clients wait. |
| `max_db_client_connections` | unlimited | *Database-wide.* Cap on client connections. Extra clients get `FATAL 53300`. |
| `pool_mode` | `session` | `session`, `transaction`, or `statement`. |
| `connect_query` | none | Run once on every new upstream connection after login. Errors are logged and ignored, and the connection stays usable. Empty string disables. |
| `query_wait_timeout_seconds` | disabled | Max time a client waits for an upstream connection. On expiry the client gets `FATAL 08P01 query_wait_timeout`. **Unset means clients wait indefinitely** (PgBouncer's default is 120). |
| `idle_transaction_timeout_seconds` | disabled | Max time a client may sit idle inside an open transaction. The client gets `FATAL 25P03`; the upstream (mid-transaction) is closed. |
| `transaction_timeout_seconds` | disabled | Max time a transaction may stay open, measured from `BEGIN`, even while a query is running. The client gets `FATAL 25P04`; the upstream is closed. Autocommit statements are not affected. |
| `client_idle_timeout_seconds` | disabled | Max time a client may stay connected without sending anything while not in a transaction (and not waiting on a query). The client gets `FATAL 57P05`; the upstream goes back to the pool. |
| `client_login_timeout_seconds` | disabled | Max time from TCP accept to the end of login. The startup packet is bounded by `pool_defaults` (the user and database aren't known yet); the rest of login uses the user's merged value. |
| `server_reset_query` | `DISCARD ALL` | Run when a connection goes back to the pool (session mode, or every mode with `_always`). A failing reset closes the connection. Empty string disables. |
| `server_reset_query_always` | false | Run `server_reset_query` in transaction and statement modes too. |
| `server_check_query` | disabled | Run on an idle connection before handing it out, if it has been idle at least `server_check_delay_seconds`. A failing check closes the connection and the client gets another one. Empty string disables. |
| `server_check_delay_seconds` | 30 | See above. `0` checks on every reuse. |
| `server_idle_timeout_seconds` | disabled | Close connections idle longer than this. Reaped every second by the background task and also checked at checkout. |
| `server_lifetime_seconds` | — | Legacy alias, used only when `server_idle_timeout_seconds` is unset at every layer. |
| `server_connect_timeout_seconds` | disabled | Max time for TCP connect **and** login to an upstream. |
| `query_rate_limit` | unlimited | New work per second for each user × database ([Rate limiting](#rate-limiting-and-traffic-control)); fractions allowed (`0.5` = one every 2s), `0` = unlimited. Not allowed on an instance. |
| `query_rate_burst` | the rate, rounded up | How many units may start at once after a quiet period. Not allowed on an instance. |
| `server_login_retry_seconds` (alias `server_login_retry`) | disabled | After a failed upstream connect or gateway-side login, wait this long before that pool tries again. Waiting clients stay queued (bounded by `query_wait_timeout_seconds`). A wrong password from a client in pass-through auth does **not** trigger it. PgBouncer's default is 15. |

`reserve_pool_size` is **not supported** and is rejected; use `pool_size`.

### Limitations

- **Password authentication only.** Clients are checked with an md5 challenge (no SCRAM towards clients yet) and there is no TLS, so passwords cross the network unencrypted. No `auth_query`: every user and password lives in the userlist.

## Read/write split

There is nothing to turn on: if a database has `replicas`, reads are routed to them. Such a database must use `pool_mode` `transaction` or `statement` (for every user and instance); session mode is a config error, because a session-mode client keeps one server connection and can't be balanced. Every time a client needs a server connection, i.e. outside a transaction, the gateway looks at the first message of that work and sends it to a replica only if it is certainly read-only. Everything else goes to the primary. A misrouted write fails on a standby, while a misrouted read only costs primary capacity, so anything uncertain goes to the primary.

**Goes to a replica:** one statement starting with `SELECT`, `WITH`, `VALUES` or `TABLE`, containing none of:

- `INTO` (`SELECT … INTO` creates a table) or `INSERT` / `UPDATE` / `DELETE` / `MERGE` (this also catches data-modifying CTEs);
- a row lock: `FOR UPDATE`, `FOR SHARE`, `FOR NO KEY UPDATE`, `FOR KEY SHARE`;
- a call to a function with side effects or session state: `nextval`, `setval`, `currval`, `lastval`, `set_config`, `txid_current`, `pg_current_xact_id`, `pg_notify`, `pg_advisory_*`, `pg_try_advisory_*`, `pg_current_wal_*`, replication-slot and backend-control functions, `lo_*`, `dblink*` (also when schema-qualified or quoted, e.g. `pg_catalog."nextval"(…)`);
- the hint `pg_gateway:primary` in a comment (see [Forcing a read to the primary](#forcing-a-read-to-the-primary)).

**Goes to the primary:** everything else, including `BEGIN … COMMIT` as a whole (even `BEGIN READ ONLY`), `SET`, `SHOW`, `EXPLAIN`, DDL, `COPY`, several statements in one query, and anything the gateway can't parse with confidence.

**Extended protocol:** a `Parse` is classified by its SQL. A named prepared statement is remembered with the instance it was prepared on, and a later `Bind` or `Describe` of it goes back there (named statements across transactions still depend on getting the same server connection, as in plain transaction pooling). Other messages go to the primary.

**Choosing a replica** (not configurable): the replica running the **fewest active queries** right now, counting server connections in use on it across every user's pool of the database. On a tie, a replica where this client's pool has an idle connection (it's reused instead of opening one), then config order. Replicas in `server_login_retry` backoff are skipped. A full replica pool makes the client wait like any pool (`query_wait_timeout_seconds`); reads don't spill to the primary because of load.

**Fallback:** if a replica can't be reached (connect or login fails), the read goes to the next replica, then to the primary. Replicas marked down by their health check are not tried at all (below).

### Replica health and failover

Built in and not configurable:

- **Health checks.** The gateway keeps one connection to each replica, logged in as the database's first `userlist` user, and runs `SELECT 1` on it every second. Connect, login and query must finish within 2 seconds. One failed check marks the replica **down**: reads skip it, and its idle pooled connections are closed. The next passing check marks it **up** again. A replica that hangs (accepts connections but never answers) is caught by the 2-second limit. Only the health check decides: a failed connect for one client's read (which can be specific to that user) just moves that read to the next instance.
- **No replica up:** reads go to the primary.
- **Dead pooled connections** (primary and replicas): an idle connection the server has closed, or that received anything while idle (a terminated backend sends a FATAL first), is discarded instead of handed out, both at checkout and by the 1s maintenance sweep (`closed_dead` in `SHOW POOLS`).
- **In-flight failover:** if a routed read loses its replica connection before the client has received anything (the server closed it, or sent a FATAL with SQLSTATE class `57P`, e.g. `pg_terminate_backend` or a shutdown), the gateway runs it again on another replica, then the primary. Only a single simple-protocol query is retried. Extended-protocol messages, writes, transactions, and reads that already returned data are never replayed; their client gets the error.

The probe connections are extra: one per replica, not counted in `pool_size` or `max_db_connections`. `SHOW REPLICAS` on the admin console shows each replica's state, check and failure counts, retries, and last error ([admin-console.md](admin-console.md#show-replicas)).

Promoting a replica when the **primary** fails is out of scope: use your HA tooling (Patroni, RDS, …) and point `primary` at the new address.

### Forcing a read to the primary

Put `pg_gateway:primary` in a SQL comment anywhere in the statement:

```sql
/* pg_gateway:primary */ SELECT balance FROM accounts WHERE id = 42;
SELECT balance FROM accounts WHERE id = 42 /* pg_gateway:primary */;
SELECT my_function_that_writes() -- pg_gateway:primary
```

- Block (`/* */`) or line (`--`) comment; other text may share the comment (`/* app=billing pg_gateway:primary */`).
- Exact and case-sensitive: `PG_GATEWAY:PRIMARY` or `pg_gateway: primary` are not hints.
- Only comments count: the same text in a string literal or quoted identifier is ignored.
- Works with the simple and the extended protocol (the hint is part of the SQL a prepared statement is parsed from; its executions stay on the primary).
- Prefer `/* */`: psql and some drivers or ORMs strip `--` comments or join lines.

Use it to read your own write right away, for a `SELECT` that calls a function that writes, or for a read that must not see replica lag. An explicit transaction (`BEGIN; SELECT …; COMMIT`) also always runs on the primary.

From an application: put the comment in the SQL string with any driver, or use the ORM's comment support, e.g. Rails `Account.where(id: 42).annotate("pg_gateway:primary")`, SQLAlchemy `select(Account).prefix_with("/* pg_gateway:primary */")`, or the raw-query API of Django, Prisma, TypeORM or Knex.

**Caveats:**

- **No read-your-writes.** The gateway doesn't track writes: a read right after a write can go to a replica that hasn't replayed it yet. If a query must see your own writes, run it inside a transaction or add the `pg_gateway:primary` hint.
- Only the replica's pool settings (`pool_size`, `connect_query`, …) apply to replica connections, as for any pool. `max_db_connections` counts primary and replica connections together.
- Replica pools appear in `SHOW POOLS` with target `replica[<i>]`.

## Example

See **[pg-gateway.example.hcl](../pg-gateway.example.hcl)** at the repo root.

```bash
PG_GATEWAY_CONFIG=pg-gateway.example.hcl cargo run -p pg-gateway
```

## Environment

| Variable | Description |
|----------|-------------|
| `PG_GATEWAY_CONFIG` | Path to HCL file. If unset, built-in defaults apply (single `postgres` → `127.0.0.1:5432`). |

## Pool modes (behavior summary)

| Mode | Upstream pinning |
|------|------------------|
| `session` | One upstream per client session; reusable after disconnect with `server_reset_query` when applicable. |
| `transaction` | Released to the pool on an idle `ReadyForQuery` once every request the client sent has been answered. Between transactions the client holds **no** upstream: the next one is checked out when the client sends its next message. |
| `statement` | Released after every completed query. **Transaction blocks are not allowed** (PgBouncer semantics): if a statement leaves the client inside a transaction (`BEGIN`), the client gets `FATAL 08P01 transaction blocks not allowed in statement pooling mode` and is disconnected, and that server connection is closed. A transaction that starts and ends within one query (`BEGIN; …; COMMIT`) is fine. |

A connection released while still inside a transaction (the client disconnected or timed out mid-transaction) is closed, never pooled.

## Rate limiting and traffic control

Limits apply when a client **starts new work**: a simple query, or an extended-protocol batch (up to `Sync`), outside a transaction block. Statements inside an open transaction are never delayed or rejected, so a transaction that started can always finish. A `BEGIN` is new work. A statement prepared separately and then executed (e.g. `tokio-postgres` `prepare` + `query`) is two batches, so two units; most drivers send one batch per query.

Over a limit, the work **waits** up to `query_wait_timeout_seconds` (unset = indefinitely). A wait that can't fit is refused right away. A refused unit gets a non-fatal `ERROR 53400` (the connection stays usable) and never reaches Postgres. Limits work in every pool mode and are **per gateway process**: three gateways allow three times the rate.

### Per user × database

`query_rate_limit` / `query_rate_burst` in `pool_defaults`, a database's `pool_config` or a userlist entry (layered as usual; `0` lifts an inherited limit):

```hcl
databases = {
  app = {
    pool_config = { query_rate_limit = 200, query_rate_burst = 400 }
    userlist = [
      { name = "batch", password = "...", pool_config = { query_rate_limit = 5 } },
    ]
  }
}
```

Error: `rate limit exceeded for user "batch" on database "app" (5 queries/s)`.

### Traffic classes

A top-level, ordered list. Each unit of work belongs to at most one class: the class named by a `/* pg_gateway:class=<name> */` comment, or else the **first** class whose filters all match. An empty filter matches everything, so a class with no filters takes every statement. Both a user limit and a class limit can apply to the same unit.

```hcl
traffic_classes = [
  # Reporting users: at most 5 busy at once, 20 new queries/s.
  { name = "reporting", users = ["reporting"], max_active_queries = 5, query_rate_limit = 20 },
  # Metabase (application_name from startup or a tracked SET): watch only.
  { name = "dashboards", application_names = ["metabase"], query_rate_limit = 50, mode = "shadow" },
  # Writes to the `app` database.
  { name = "app-writes", databases = ["app"], statements = "write", query_rate_limit = 500 },
]
```

| Field | Meaning |
|-------|---------|
| `name` | Required, unique; letters, digits, `_`, `-`. Used by the comment tag and in errors. |
| `databases`, `users`, `application_names` | Lists of logical databases, users, client `application_name` values (from the startup packet, or the last tracked `SET application_name`). Empty = any. |
| `statements` | `any` (default), `read` (statements read routing would send to a replica), `write` (everything else). |
| `query_rate_limit`, `query_rate_burst` | Rate for the whole class, as above. |
| `max_active_queries` | Clients of the class busy at once. A client is busy from the start of its work until the server is idle again, so a transaction holds its slot until it ends. |
| `mode` | `enforce` (default) or `shadow`: never waits or rejects, only counts what would have been limited (`shadowed` in `SHOW TRAFFIC`). |

At least one of `query_rate_limit` / `max_active_queries` is required. Errors: `rate limit exceeded for traffic class "reporting" (20 queries/s)`, `too many active queries for traffic class "reporting" (max 5)`.

`SHOW TRAFFIC` on the admin console lists every limiter with its limits and its `active`, `admitted`, `waited`, `rejected` and `shadowed` counts ([admin-console.md](admin-console.md#show-traffic)).

Limits are on how many queries **start**, not on how much CPU or I/O each one uses.

## SET tracking

In `transaction` and `statement` mode a client's statements run on whichever server connection is free, so a plain `SET` would stay behind on one connection and leak to the next client. The gateway instead remembers each client's session settings and each pooled connection's settings. Not configurable.

- **Follows the client:** before a client's work runs on a connection, the gateway makes the connection carry exactly the client's settings, in one round trip (`RESET name; SET name = value; …`, or `RESET ALL` for a client with none). This includes replica connections used for routed reads.
- **Affinity:** at checkout, an idle connection already carrying exactly the client's settings is preferred over the most recently used one, so nothing needs applying (`settings_matched` vs `settings_applied` in `SHOW POOLS`).
- **Never leaks:** a client with no settings gets a clean connection, or a reset one.

**Tracked** (a single statement, simple query protocol, outside a transaction block, and only once it succeeds): `SET [SESSION] name = value` / `TO value`, `SET name TO DEFAULT`, `RESET name`, `RESET ALL`, `DISCARD ALL`, `SET TIME ZONE`, `SET NAMES`, `SET SCHEMA`. `SET LOCAL` ends with its transaction and needs no tracking.

**Not followed:** `SET` inside a transaction block, in a multi-statement query or via the extended protocol, `SET ROLE` / `SET SESSION AUTHORIZATION`, `set_config()`, other `RESET`/`DISCARD` forms. The gateway marks that connection's state unknown and runs `DISCARD ALL` before it is pooled again, so the change can't reach another client. The client loses that change too: send such settings as plain `SET` statements outside transactions.

Caveats: `RESET` returns a parameter to its server default, not to a value set by `connect_query`. Session mode is unaffected (one connection per client, `server_reset_query` on release).

Details: [README.md](../README.md#connection-pooling-modes).

## Admin visibility

Configured limits, live counts, per-pool counters, client states, and the effective value and source layer of every setting are exposed via **`pg_gateway`** (`SHOW DATABASES`, `SHOW POOLS`, `SHOW CLIENTS`, `SHOW POOL_CONFIG`). Column list: [admin-console.md](admin-console.md).

PgBouncer parity for admin columns: [pgbouncer-admin-comparison.md](pgbouncer-admin-comparison.md).