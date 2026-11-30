---
name: writing-tests
description: How to write tests for pg-gateway — unit tests (pure logic, in-process mock upstream) and e2e tests (real Postgres + the real gateway Docker image, nothing mocked). Use when adding or changing any test, when covering a pool_config option, or when a test is flaky. Tests must be deterministic.
---

# Writing tests for pg-gateway

Two rules decide everything below:

1. **Deterministic.** A test passes or fails for the same reason on every run, on a laptop and on
   a loaded CI runner. No fixed sleeps, no reliance on scheduling, no luck.
2. **E2E is as real as prod.** E2E tests run the real `pg-gateway` binary (Docker image built from
   `docker/Dockerfile`) in front of a real Postgres, talking the real wire protocol through a real
   client (`tokio-postgres`). Nothing in that path is mocked, stubbed or faked.

## Pick the layer

| What you are testing | Layer | Where |
|---|---|---|
| Pure logic: config merge/validation, deadline math, statement/transaction detection, admin SQL mapping, wire encoding | **Unit** | `#[cfg(test)] mod tests` next to the code, or `src/<module>/tests.rs` |
| HCL parsing and layering of the whole config file | **Config** | `crates/pg-gateway/tests/config_hcl.rs` |
| Pool internals that are hard to reach from outside (slot accounting, eviction, backoff) | **Unit** with the in-process `MockPg` | `src/pool/tests.rs`, `src/connection/server_tests.rs` |
| Anything a user or operator would observe: what a client gets, what Postgres executes, when connections open/close, timeouts, limits, pool modes, admin console | **E2E** | `crates/pg-gateway/tests/e2e/*.rs` |

Every `pool_config` option needs **at least one e2e test proving its runtime effect**, plus unit
tests for its edge cases. A config-parse test alone does not count as coverage.

The in-process `MockPg` (`src/pool/tests.rs`) is allowed **only in unit tests**. Never import it,
or write anything like it, under `tests/e2e/`.

## E2E: how the harness works

```
tests/e2e/e2e.rs            entry point ([[test]] name = "e2e"); add `mod <file>;` for new files
tests/e2e/setup/
  runner.rs                 runner::run(name, config_hcl, |ctx| async { … }) — fresh stack per test
  postgres.rs               Postgres container (testcontainers), log_statement=all, own network
  gateway.rs                pg-gateway:latest container on the same network, config copied in
  config.rs                 SINGLE_PRIMARY fixture + upstream host/port rewrite
  admin.rs                  admin console helpers: rows(), pool_state(), client_states()
  pg_log.rs                 parse Postgres' statement log into (backend pid, sql)
tests/e2e/fixtures/gateway.single-primary.hcl
```

Each test gets a **unique id → its own Docker network, Postgres container and gateway
container**. Tests never share state, so they can run in parallel and in any order. On failure
the runner dumps both containers' logs to `test-logs/<test_name>/`.

### Run

```bash
# The e2e tests start the image `pg-gateway:latest`. Rebuild it after every change to src/,
# or you are testing a stale binary.
docker build -t pg-gateway:latest -f docker/Dockerfile .
cargo test -p pg-gateway --test e2e -- --nocapture            # all e2e
cargo test -p pg-gateway --test e2e <name_substring> -- --nocapture

cargo test -p pg-protocol && cargo test -p pg-gateway --lib     # unit
cargo test -p pg-gateway --test config_hcl                      # config
```

CI (`.github/workflows/e2e.yml`) runs unit first, then builds the image and runs e2e.

### Template

Follow `tests/e2e/pool_mode.rs`; reuse its helpers (`run_with`, `with_pool_config`,
`GatewayClient`, `wait_for_pool`, `wait_for_logged`, `pids_that_ran`, `SeededOrder`). If a new
file needs them, move them into `setup/` instead of copying. The template below also uses
`wait_until(context, what, async-condition)`, a generic form of `wait_for_pool` (same
poll + deadline + "last state" message). Add it to `setup/` the first time you need it.

```rust
#[tokio::test]
async fn idle_transaction_timeout_disconnects_client_and_closes_server_connection() -> Result<()> {
    let config = with_pool_config(SINGLE_PRIMARY, &[
        ("pool_mode", Value::from("transaction")),
        ("idle_transaction_timeout_seconds", Value::from(1)),
    ])?;
    runner::run("idle_transaction_timeout_disconnects_client_and_closes_server_connection", &config, |context| async move {
        let client = GatewayClient::connect(&context).await?;
        client.run("BEGIN").await?;
        let pid = client.pid("in-tx").await?;

        // Wait for the effect, not for the clock: poll until the gateway has dropped the client.
        wait_until(&context, "client gone", || async {
            Ok(admin::client_states(&context.gateway).await?.is_empty())
        }).await?;

        // The client sees an error, not a silent hang.
        ensure!(client.run("SELECT 1").await.is_err());
        // The server connection was closed, not returned to the pool mid-transaction.
        let state = wait_for_pool(&context, "nothing idle", |p| p.idle == 0 && p.active == 0).await?;
        ensure!(state.connections_opened == 1, "{state:?}");
        // Postgres saw the transaction start on that backend.
        let log = wait_for_logged(&context, &tagged("in-tx")).await?;
        ensure!(pids_that_ran(&log, &tagged("in-tx")) == [pid]);
        Ok(())
    })
    .await
}
```

### Assert from three independent viewpoints

A good e2e test checks the behaviour from as many of these as apply:

1. **The client**: what a real `tokio-postgres` client receives (rows, `SHOW` values, errors and
   their message text, disconnects). Use `pg_backend_pid()` to identify the server connection.
2. **The gateway**: its own counters through the admin console (`admin::pool_state`,
   `admin::client_states`, `admin::rows("SHOW …")`).
3. **Postgres**: what actually ran, and on which backend, from its statement log
   (`context.postgres.statements()`, `wait_for_logged`, `pids_that_ran`). Make each statement
   unique with a tag (`tagged("…")`) so it can be found in the log.

If two viewpoints disagree, that is a bug; do not loosen the test.

### Realism checklist (e2e)

- Real gateway image, real Postgres image, real client library. No mock servers, no fake
  sockets, no stubbed clocks, no test-only flags or code paths in the gateway for e2e.
- Configure behaviour **only through HCL**, the same way an operator would
  (`with_pool_config` / a fixture). If a behaviour can't be configured, it can't be e2e tested
  yet; add the config first.
- Go through the same ports and auth a production client uses (password from the userlist,
  `dbname=pg_gateway_test`, admin via `dbname=pg_gateway`).
- To make something slow or fail, use **real Postgres features**: `pg_sleep(n)`, a real syntax
  or constraint error, `pg_terminate_backend(pid)` from a direct Postgres connection
  (`context.postgres.connection_string()`), a wrong password, `ALTER ROLE … CONNECTION LIMIT`.
  Not a hand-written fake server.
- Use simple-protocol `client.run(...)` when you need the exact SQL in Postgres' log; use the
  extended protocol (`query`, prepared statements) when the behaviour under test involves it.
  Cover both where the gateway treats them differently.

## Determinism rules (all layers)

**Never use a fixed sleep to wait for something to happen.** Poll the observable condition with a
deadline and fail with the last observed state:

```rust
const WAIT: Duration = Duration::from_secs(10);   // e2e; unit tests use ~2s
loop {
    let state = admin::pool_state(&context.gateway).await?;
    if want(&state) { return Ok(state); }
    if Instant::now() > deadline { bail!("never reached `{what}`; last state {state:?}"); }
    tokio::time::sleep(Duration::from_millis(100)).await;   // poll interval only
}
```

The deadline is a safety net that only matters when the test is already failing; it must be
much longer than the expected time.

**Testing timeouts** (`*_timeout_seconds`, `server_check_delay`, `server_login_retry`):
- Configure the smallest whole value the option allows (usually `1` second) so the test is fast.
- Assert the **outcome** (client got the error, connection closed, counter incremented) by
  polling; don't assert elapsed wall-clock time to the millisecond. If timing matters, assert a
  generous lower bound (e.g. `elapsed >= 1s`) and a loose upper bound (e.g. `< 1s + WAIT`).
- To prove something did **not** happen before the timeout, first prove the system reached the
  pre-timeout state (e.g. `client_states == ["idle_in_transaction"]`), then poll for the
  post-timeout state.
- Unit tests of pure timing logic (e.g. `next_deadline`) take `Instant`/`Duration` as inputs;
  never read the real clock inside them.

**Concurrency and ordering:**
- Make interleavings explicit: start client A, *wait until* the admin console shows it
  active/waiting, then start client B. Never rely on spawn order.
- "Random" order uses a fixed seed (`SeededOrder(0x5eed_cafe)`), so a failure reproduces.
- Don't assume specific backend pid values or that Postgres reuses a pid; compare pids returned
  in the same test.
- Don't assert on log lines or counters that other background activity (warm-up, health checks,
  `min_pool_size` maintenance) can also produce. Account for them, or configure them off for
  that test.

**Isolation:**
- Each e2e test uses `runner::run` with a unique test name. Never reuse containers, ports, global
  state or files across tests.
- Test names are full sentences of behaviour:
  `transaction_mode_idle_clients_hold_no_server_connection`. The same string is passed to
  `runner::run` (it names the log directory).
- Tests must pass with `--test-threads=1` and with the default parallelism.

**Failures must explain themselves:** use `ensure!(cond, "...{state:?}")` / `bail!` with the
observed values, and `.context("...")` on every `?` that crosses a boundary (connect, query,
admin).

## Anti-patterns (do not add; fix when touching)

| Pattern | Why it's wrong | Do instead |
|---|---|---|
| `tokio::time::sleep(…)` then assert | Passes or fails depending on machine load | Poll the condition with a deadline |
| `if !skip_unless_db_e2e() { return; }` (old `tests/e2e/common/integration.rs` style, still used by `tests/e2e/admin.rs`) | A test that silently returns counts as **passed** without running | Use `setup::runner::run`; missing Docker should fail the run, not skip it |
| A mock or fake upstream in e2e | Not what prod runs | Real Postgres container + real Postgres features |
| Asserting exact millisecond durations | Timing jitter | Assert the outcome; loose bounds if time matters |
| One test checking several unrelated options | A failure doesn't say what broke; harder to keep deterministic | One behaviour per test |
| Test-only branches in `src/` for e2e | E2E no longer matches prod | Configure through HCL |
| Copying helpers between e2e files | Drift | Move them to `tests/e2e/setup/` |

Existing debt to fix when you touch these files: fixed sleeps in `src/pool/tests.rs` (around
lines 174, 223, 366, 541) and the legacy `tests/e2e/admin.rs` (skip-on-missing-env plus fixed
sleeps). Port `admin.rs` to `setup::runner::run`.

## Covering a config option: checklist

For each `pool_config` key (see `src/pool_config.rs` and `docs/configuration.md`):

- [ ] **Effect, e2e**: with the option set, the observable behaviour happens (client, gateway and
      Postgres views).
- [ ] **Default/disabled, e2e or unit**: unset (and `0` for timeouts, empty string for queries)
      means the behaviour does not happen.
- [ ] **Boundary**: exactly at the limit vs one past it (e.g. `pool_size` clients vs
      `pool_size + 1`; `max_db_client_connections` N vs N+1).
- [ ] **Recovery**: after the limit or timeout fires, the pool is healthy. The next client works,
      counters are consistent, nothing leaked.
- [ ] **Layering**: when the option can be overridden (database → instance → user), at least one
      test shows the override taking effect at runtime, not only in `resolve()`.
- [ ] **Per pool mode** where the behaviour differs (session / transaction / statement).
- [ ] **Validation**: invalid values or forbidden layers are rejected in `config_hcl.rs` /
      `pool_config.rs` unit tests.

## Before you finish

```bash
docker build -t pg-gateway:latest -f docker/Dockerfile .
cargo test -p pg-protocol && cargo test -p pg-gateway --lib && cargo test -p pg-gateway --test config_hcl
cargo test -p pg-gateway --test e2e -- --nocapture
# Flakiness check for every new or changed e2e test: run it repeatedly, it must pass every time.
for i in $(seq 1 10); do cargo test -p pg-gateway --test e2e <new_test_name> -q || break; done
```

A test that failed even once in that loop is not done. Find the race and remove it; don't add
retries and don't increase a sleep.
