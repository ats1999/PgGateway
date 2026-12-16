//! Pool modes against a real Postgres, checked three ways:
//! - which server connection ran a statement: `pg_backend_pid()` from the client,
//! - the gateway's own view: admin console `pools` / `clients` tables,
//! - what Postgres actually executed and on which backend: its statement log
//!   (`log_statement = all`, see `setup::postgres`).
//!
//! No test relies on timing or on a pid being reused by chance: waits poll a condition with a
//! deadline, and "random" client order comes from a fixed seed.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{tagged, GatewayClient},
    config::{with_pool_config, SINGLE_PRIMARY},
    pg_log::{pids_that_ran, position},
    runner,
    test_context::TestContext,
    wait::{wait_for_logged, wait_for_pool, wait_until},
};

const RESET_QUERY: &str = "DISCARD ALL";

// ── harness ────────────────────────────────────────────────────────────────────────────

/// `setup::runner::run` with the single-primary fixture plus this test's `pool_config`.
async fn run_with<F, Fut>(test_name: &str, mode: &str, pool_size: i64, test: F) -> Result<()>
where
    F: FnOnce(Arc<TestContext>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let overrides = [
        ("pool_mode", Value::from(mode)),
        ("pool_size", Value::from(pool_size)),
        // A client waiting for a server connection gives up after 2s with a FATAL.
        ("query_wait_timeout_seconds", Value::from(2)),
    ];
    let config = with_pool_config(SINGLE_PRIMARY, &overrides)?;
    runner::run(test_name, &config, test).await
}

/// Fixed-seed xorshift: "random" client order that is the same on every run.
struct SeededOrder(u64);

impl SeededOrder {
    fn next_below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

// ── session ────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn session_mode_gives_each_client_its_own_connection_for_the_whole_session() -> Result<()> {
    run_with(
        "session_mode_gives_each_client_its_own_connection_for_the_whole_session",
        "session",
        3,
        |context| async move {
            let mut clients = Vec::new();
            let mut pids = Vec::new();
            for i in 0..3 {
                let client = GatewayClient::connect(&context).await?;
                pids.push(client.pid(&format!("open-c{i}")).await?);
                clients.push(client);
            }
            ensure!(
                pids.iter().collect::<HashSet<_>>().len() == 3,
                "each client needs its own backend: {pids:?}"
            );

            // All three server connections stay assigned while the clients sit idle.
            let pinned = wait_for_pool(&context, "3 active, 0 idle", |p| {
                p.active == 3 && p.idle == 0
            })
            .await?;
            ensure!(pinned.connections_opened == 3, "{pinned:?}");
            ensure!(admin::client_states(&context.gateway).await? == ["idle", "idle", "idle"]);

            // Random order across clients, many rounds: every statement stays on its client's backend.
            let mut order = SeededOrder(0x5eed_cafe);
            let mut expected = Vec::new();
            for round in 0..30 {
                let i = order.next_below(3);
                let tag = format!("c{i}-round{round}");
                let pid = clients[i].pid(&tag).await?;
                ensure!(
                    pid == pids[i],
                    "round {round}: client {i} moved from {} to {pid}",
                    pids[i]
                );
                expected.push((tagged(&tag), pids[i]));
            }

            // The gateway opened no extra connections and still has all three pinned.
            let after = admin::pool_state(&context.gateway).await?;
            ensure!(
                after.active == 3 && after.idle == 0 && after.connections_opened == 3,
                "{after:?}"
            );

            // Postgres ran every statement on the backend of the client that sent it.
            let log = wait_for_logged(&context, &expected.last().unwrap().0).await?;
            for i in 0..3 {
                ensure!(pids_that_ran(&log, &tagged(&format!("open-c{i}"))) == [pids[i]]);
            }
            for (sql, pid) in &expected {
                ensure!(
                    pids_that_ran(&log, sql) == [*pid],
                    "`{sql}` should run once on {pid}"
                );
            }
            ensure!(
                pids_that_ran(&log, RESET_QUERY).is_empty(),
                "no reset while clients are connected"
            );

            for client in clients {
                client.close().await;
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn session_mode_full_pool_makes_the_next_client_wait() -> Result<()> {
    run_with(
        "session_mode_full_pool_makes_the_next_client_wait",
        "session",
        1,
        |context| async move {
            let holder = GatewayClient::connect(&context).await?;
            let pid = holder.pid("holder").await?;
            wait_for_pool(&context, "1 active", |p| p.active == 1 && p.idle == 0).await?;

            // The only server connection is pinned to `holder`: this login waits, then times out.
            ensure!(
                GatewayClient::connect(&context).await.is_err(),
                "second client must not get a connection"
            );
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(state.wait_timeouts == 1 && state.active == 1, "{state:?}");

            holder.close().await;
            wait_for_pool(&context, "released to idle", |p| {
                p.active == 0 && p.idle == 1
            })
            .await?;

            let next = GatewayClient::connect(&context).await?;
            ensure!(
                next.pid("next").await? == pid,
                "the released connection serves the next client"
            );
            ensure!(
                admin::pool_state(&context.gateway)
                    .await?
                    .connections_opened
                    == 1
            );
            next.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn session_mode_resets_the_connection_before_the_next_client() -> Result<()> {
    run_with(
        "session_mode_resets_the_connection_before_the_next_client",
        "session",
        1,
        |context| async move {
            let first = GatewayClient::connect(&context).await?;
            let pid = first.pid("first").await?;
            first.run("SET application_name = 'leaky'").await?;
            first.run("CREATE TEMP TABLE leaky (id int)").await?;
            first.close().await;
            wait_for_pool(&context, "released to idle", |p| {
                p.active == 0 && p.idle == 1
            })
            .await?;

            // Postgres saw the reset query on that backend, after the first client's statements.
            let log = wait_for_logged(&context, RESET_QUERY).await?;
            let last_of_first = position(&log, 0, pid, "CREATE TEMP TABLE leaky (id int)")
                .context("client statement not logged")?;
            ensure!(
                position(&log, last_of_first, pid, RESET_QUERY).is_some(),
                "DISCARD ALL must follow on {pid}"
            );

            let second = GatewayClient::connect(&context).await?;
            ensure!(
                second.pid("second").await? == pid,
                "pool_size = 1: same backend"
            );
            ensure!(
                second.show("application_name").await? != "leaky",
                "settings must be reset"
            );
            let temp = second.run("SELECT to_regclass('pg_temp.leaky')").await?;
            ensure!(temp[0][0].is_none(), "temp tables must be dropped");
            second.close().await;
            Ok(())
        },
    )
    .await
}

// ── transaction ────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn transaction_mode_idle_clients_hold_no_server_connection() -> Result<()> {
    run_with(
        "transaction_mode_idle_clients_hold_no_server_connection",
        "transaction",
        3,
        |context| async move {
            let mut clients = Vec::new();
            for i in 0..3 {
                let client = GatewayClient::connect(&context).await?;
                client.pid(&format!("c{i}")).await?;
                clients.push(client);
            }

            // Three connected clients, none in a transaction: every server connection is back in the pool.
            let state = wait_for_pool(&context, "0 active", |p| p.active == 0).await?;
            ensure!(state.idle >= 1, "{state:?}");
            ensure!(admin::client_states(&context.gateway).await? == ["idle", "idle", "idle"]);

            // Released between transactions without a reset query (PgBouncer semantics).
            let log = wait_for_logged(&context, &tagged("c2")).await?;
            ensure!(
                pids_that_ran(&log, RESET_QUERY).is_empty(),
                "transaction mode must not run DISCARD ALL"
            );

            for client in clients {
                client.close().await;
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn transaction_mode_open_transaction_keeps_its_connection() -> Result<()> {
    run_with(
        "transaction_mode_open_transaction_keeps_its_connection",
        "transaction",
        1,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;

            a.run("BEGIN").await?;
            let pid = a.pid("a-in-txn").await?;
            wait_for_pool(&context, "1 active", |p| p.active == 1).await?;
            ensure!(admin::client_states(&context.gateway)
                .await?
                .contains(&"idle_in_transaction".to_string()));

            // `a` holds the only connection inside its transaction: `b` waits, then times out.
            ensure!(
                b.pid("b-blocked").await.is_err(),
                "b must not run while a's transaction is open"
            );
            ensure!(admin::pool_state(&context.gateway).await?.wait_timeouts == 1);

            ensure!(a.pid("a-still-in-txn").await? == pid);
            a.run("COMMIT").await?;
            wait_for_pool(&context, "released after COMMIT", |p| {
                p.active == 0 && p.idle == 1
            })
            .await?;

            let c = GatewayClient::connect(&context).await?;
            ensure!(c.pid("c-after-commit").await? == pid);

            // Postgres ran the whole transaction on one backend and never saw b's statement.
            let log = wait_for_logged(&context, &tagged("c-after-commit")).await?;
            let begin = position(&log, 0, pid, "BEGIN").context("BEGIN not logged")?;
            let inside =
                position(&log, begin, pid, &tagged("a-still-in-txn")).context("txn statement")?;
            ensure!(position(&log, inside, pid, "COMMIT").is_some());
            ensure!(
                pids_that_ran(&log, &tagged("b-blocked")).is_empty(),
                "b's query must never reach Postgres"
            );

            a.close().await;
            b.close().await;
            c.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn transaction_mode_failed_transaction_holds_the_connection_until_rollback() -> Result<()> {
    run_with(
        "transaction_mode_failed_transaction_holds_the_connection_until_rollback",
        "transaction",
        1,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;

            a.run("BEGIN").await?;
            ensure!(a.run("SELECT 1/0").await.is_err());
            let held = admin::pool_state(&context.gateway).await?;
            ensure!(
                held.active == 1,
                "a failed transaction still holds its connection: {held:?}"
            );
            ensure!(admin::client_states(&context.gateway)
                .await?
                .contains(&"idle_in_transaction".to_string()));

            a.run("ROLLBACK").await?;
            wait_for_pool(&context, "released after ROLLBACK", |p| p.active == 0).await?;
            ensure!(b.pid("b-after-rollback").await.is_ok());

            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn transaction_mode_set_does_not_leak_to_the_next_client() -> Result<()> {
    run_with(
        "transaction_mode_set_does_not_leak_to_the_next_client",
        "transaction",
        1,
        |context| async move {
            // One server connection, two clients. The gateway tracks a's SET (see
            // set_tracking.rs), so before b uses that connection its settings are reset.
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;

            let pid = a.pid("a").await?;
            a.run("SET application_name = 'from_a'").await?;
            ensure!(b.pid("b").await? == pid, "pool_size = 1: same backend");
            ensure!(
                b.show("application_name").await? != "from_a",
                "a's SET must not reach b"
            );

            // Postgres: RESET ALL ran on that backend between a's SET and b's statement; no
            // DISCARD ALL (the state was known, only settings needed resetting).
            let log = wait_for_logged(&context, &tagged("b")).await?;
            let set = position(&log, 0, pid, "SET application_name = 'from_a'").context("SET")?;
            let reset =
                position(&log, set, pid, "RESET ALL").context("RESET ALL must follow the SET")?;
            ensure!(position(&log, reset, pid, &tagged("b")).is_some());
            ensure!(pids_that_ran(&log, RESET_QUERY).is_empty());

            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

// ── statement ──────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn statement_mode_releases_after_every_statement() -> Result<()> {
    run_with(
        "statement_mode_releases_after_every_statement",
        "statement",
        3,
        |context| async move {
            let mut clients = Vec::new();
            for _ in 0..3 {
                clients.push(GatewayClient::connect(&context).await?);
            }

            let mut order = SeededOrder(0x0ddb_a11);
            let mut last_tag = String::new();
            for round in 0..15 {
                let i = order.next_below(3);
                last_tag = format!("c{i}-round{round}");
                clients[i].pid(&last_tag).await?;
                // Back in the pool as soon as the statement is done.
                wait_for_pool(&context, "0 active", |p| p.active == 0).await?;
            }
            ensure!(admin::client_states(&context.gateway).await? == ["idle", "idle", "idle"]);

            let log = wait_for_logged(&context, &tagged(&last_tag)).await?;
            ensure!(pids_that_ran(&log, RESET_QUERY).is_empty());

            for client in clients {
                client.close().await;
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn statement_mode_rejects_a_transaction_block() -> Result<()> {
    run_with(
        "statement_mode_rejects_a_transaction_block",
        "statement",
        1,
        |context| async move {
            // PgBouncer semantics: in statement mode every statement is its own transaction.
            let client = GatewayClient::connect(&context).await?;
            let pid = client.pid("before").await?;
            let message = client.run_err("BEGIN").await?;
            ensure!(
                message == "transaction blocks not allowed in statement pooling mode",
                "{message}"
            );

            // The client is disconnected, and the connection (left inside BEGIN) is closed.
            wait_until(
                "client gone",
                || admin::client_states(&context.gateway),
                |s| s.is_empty(),
            )
            .await?;
            let state =
                wait_for_pool(&context, "nothing left", |p| p.active == 0 && p.idle == 0).await?;
            ensure!(state.closed_in_transaction == 1, "{state:?}");

            // Other clients are unaffected and get a fresh connection.
            let next = GatewayClient::connect(&context).await?;
            ensure!(next.pid("after").await? != pid);
            next.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn statement_mode_allows_a_transaction_inside_a_single_query() -> Result<()> {
    run_with("statement_mode_allows_a_transaction_inside_a_single_query", "statement", 1, |context| async move {
        // BEGIN … COMMIT in one query ends outside a transaction: nothing to pool across.
        let client = GatewayClient::connect(&context).await?;
        client.run("CREATE TABLE stmt_items (id int)").await?;
        client.run("BEGIN; INSERT INTO stmt_items VALUES (1); INSERT INTO stmt_items VALUES (2); COMMIT").await?;
        ensure!(client.run("SELECT count(*) FROM stmt_items").await?[0][0].as_deref() == Some("2"));
        // Extended protocol, autocommit: fine too.
        let rows = client.inner().query("SELECT count(*)::int FROM stmt_items WHERE id = $1", &[&1_i32]).await?;
        ensure!(rows[0].get::<_, i32>(0) == 1);
        ensure!(admin::pool_state(&context.gateway).await?.closed_in_transaction == 0);
        client.close().await;
        Ok(())
    })
    .await
}
