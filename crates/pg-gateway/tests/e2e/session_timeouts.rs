//! Client-facing session timeouts against a real Postgres: `idle_transaction_timeout`,
//! `transaction_timeout`, `client_idle_timeout`.
//!
//! Every timeout is 1s (the smallest value) and every check polls for the outcome (client got
//! the FATAL, admin console shows the client gone, pool counters), never the clock.

use std::time::{Duration, Instant};

use anyhow::{ensure, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{tagged, GatewayClient},
    config::{with_pool_config, SINGLE_PRIMARY},
    pg_log::{pids_that_ran, position},
    runner,
    wait::{wait_for_logged, wait_for_pool, wait_until, WAIT},
};

// ── idle_transaction_timeout ───────────────────────────────────────────────────────────

#[tokio::test]
async fn idle_transaction_timeout_disconnects_client_and_closes_server_connection() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("transaction")),
            ("idle_transaction_timeout_seconds", Value::from(1)),
        ],
    )?;
    runner::run(
        "idle_transaction_timeout_disconnects_client_and_closes_server_connection",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("BEGIN").await?;
            // Taken before the last statement is sent: the gateway starts its idle timer when that
            // statement's reply arrives from Postgres, which is later.
            let idle_from = Instant::now();
            let pid = client.pid("in-tx").await?;

            // The gateway ends the session on its own and says why.
            let reason = client.disconnect_reason().await?;
            ensure!(
                reason == "idle_transaction_timeout: transaction idle for more than 1s",
                "unexpected error: {reason}"
            );
            ensure!(
                idle_from.elapsed() >= Duration::from_secs(1),
                "fired early: {:?}",
                idle_from.elapsed()
            );

            wait_until(
                "client gone",
                || admin::client_states(&context.gateway),
                |s| s.is_empty(),
            )
            .await?;
            // The server connection was closed, not returned to the pool mid-transaction.
            let state =
                wait_for_pool(&context, "nothing left", |p| p.idle == 0 && p.active == 0).await?;
            ensure!(
                state.closed_in_transaction == 1 && state.connections_opened == 1,
                "{state:?}"
            );

            // Postgres saw the transaction on that backend.
            let log = wait_for_logged(&context, &tagged("in-tx")).await?;
            let begin = position(&log, 0, pid, "BEGIN")
                .ok_or_else(|| anyhow::anyhow!("BEGIN not logged on {pid}"))?;
            ensure!(position(&log, begin, pid, &tagged("in-tx")).is_some());

            // Recovery: the next client gets a fresh, clean server connection.
            let next = GatewayClient::connect(&context).await?;
            let next_pid = next.pid("next").await?;
            ensure!(
                next_pid != pid,
                "the timed-out connection must not be reused"
            );
            let state = wait_for_pool(&context, "one new connection", |p| {
                p.active == 0 && p.idle == 1
            })
            .await?;
            ensure!(state.connections_opened == 2, "{state:?}");
            next.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn idle_transaction_timeout_does_not_fire_while_a_query_runs() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[("idle_transaction_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "idle_transaction_timeout_does_not_fire_while_a_query_runs",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("BEGIN").await?;
            // Busy for 2s inside the transaction: not idle, so no timeout.
            client.run("SELECT pg_sleep(2)").await?;
            client.run("COMMIT").await?;
            ensure!(admin::client_states(&context.gateway).await? == ["idle"]);
            ensure!(
                admin::pool_state(&context.gateway)
                    .await?
                    .closed_in_transaction
                    == 0
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}

// ── transaction_timeout ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn transaction_timeout_kills_a_transaction_even_while_a_query_runs() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[("transaction_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "transaction_timeout_kills_a_transaction_even_while_a_query_runs",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let started = Instant::now();
            client.run("BEGIN").await?;
            let pid = client.pid("in-tx").await?;

            // The query would run for 60s; the gateway answers it with the timeout after ~1s.
            let error = client.run_err("SELECT pg_sleep(60)").await?;
            ensure!(
                error == "transaction_timeout: transaction open for more than 1s",
                "unexpected error: {error}"
            );
            let elapsed = started.elapsed();
            ensure!(
                elapsed >= Duration::from_secs(1) && elapsed < Duration::from_secs(1) + WAIT,
                "{elapsed:?}"
            );

            wait_until(
                "client gone",
                || admin::client_states(&context.gateway),
                |s| s.is_empty(),
            )
            .await?;
            let state =
                wait_for_pool(&context, "nothing left", |p| p.idle == 0 && p.active == 0).await?;
            ensure!(state.closed_in_transaction == 1, "{state:?}");

            // Postgres was running the query on that backend when the gateway gave up.
            let log = wait_for_logged(&context, "SELECT pg_sleep(60)").await?;
            ensure!(pids_that_ran(&log, "SELECT pg_sleep(60)") == [pid]);

            // Recovery: the slot was freed; the next client gets a new backend.
            let next = GatewayClient::connect(&context).await?;
            ensure!(next.pid("next").await? != pid);
            next.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn transaction_timeout_does_not_apply_outside_a_transaction() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[("transaction_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "transaction_timeout_does_not_apply_outside_a_transaction",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            // A single statement in autocommit is not an open transaction block.
            client.run("SELECT pg_sleep(2)").await?;
            // A short transaction finishes well inside the limit.
            client.run("BEGIN").await?;
            client.run("COMMIT").await?;
            ensure!(admin::client_states(&context.gateway).await? == ["idle"]);
            client.close().await;
            Ok(())
        },
    )
    .await
}

// ── client_idle_timeout ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn client_idle_timeout_disconnects_idle_session_mode_client_and_keeps_its_connection(
) -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("client_idle_timeout_seconds", Value::from(1)),
        ],
    )?;
    runner::run(
        "client_idle_timeout_disconnects_idle_session_mode_client_and_keeps_its_connection",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let pid = client.pid("before-idle").await?;

            let reason = client.disconnect_reason().await?;
            ensure!(
                reason == "client_idle_timeout: client idle for more than 1s",
                "unexpected error: {reason}"
            );
            wait_until(
                "client gone",
                || admin::client_states(&context.gateway),
                |s| s.is_empty(),
            )
            .await?;

            // Outside a transaction the server connection is healthy: reset and pooled, not closed.
            let state = wait_for_pool(&context, "back in the pool", |p| {
                p.active == 0 && p.idle == 1
            })
            .await?;
            ensure!(state.closed_in_transaction == 0, "{state:?}");
            let log = wait_for_logged(&context, "DISCARD ALL").await?;
            ensure!(pids_that_ran(&log, "DISCARD ALL") == [pid]);

            let next = GatewayClient::connect(&context).await?;
            ensure!(
                next.pid("next").await? == pid,
                "the pooled connection serves the next client"
            );
            next.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn client_idle_timeout_disconnects_idle_transaction_mode_client() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("transaction")),
            ("client_idle_timeout_seconds", Value::from(1)),
        ],
    )?;
    runner::run(
        "client_idle_timeout_disconnects_idle_transaction_mode_client",
        &config,
        |context| async move {
            // Transaction mode: the idle client holds no server connection, a different code path.
            let client = GatewayClient::connect(&context).await?;
            let pid = client.pid("before-idle").await?;

            let reason = client.disconnect_reason().await?;
            ensure!(
                reason == "client_idle_timeout: client idle for more than 1s",
                "unexpected error: {reason}"
            );
            wait_until(
                "client gone",
                || admin::client_states(&context.gateway),
                |s| s.is_empty(),
            )
            .await?;

            let state = wait_for_pool(&context, "connection still pooled", |p| {
                p.active == 0 && p.idle == 1
            })
            .await?;
            ensure!(
                state.connections_opened == 1 && state.closed_in_transaction == 0,
                "{state:?}"
            );
            let next = GatewayClient::connect(&context).await?;
            ensure!(next.pid("next").await? == pid);
            next.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn client_idle_timeout_does_not_disconnect_a_client_inside_a_transaction() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("client_idle_timeout_seconds", Value::from(1)),
        ],
    )?;
    runner::run(
        "client_idle_timeout_does_not_disconnect_a_client_inside_a_transaction",
        &config,
        |context| async move {
            // `in_tx` goes quiet inside a transaction *before* `outside` goes quiet outside one, so
            // once `outside` has been timed out, `in_tx` has been quiet at least as long.
            let in_tx = GatewayClient::connect(&context).await?;
            in_tx.run("BEGIN").await?;
            let pid = in_tx.pid("in-tx").await?;
            let outside = GatewayClient::connect(&context).await?;
            outside.pid("outside").await?;

            let reason = outside.disconnect_reason().await?;
            ensure!(
                reason.starts_with("client_idle_timeout"),
                "unexpected error: {reason}"
            );
            let states = wait_until(
                "only the transaction left",
                || admin::client_states(&context.gateway),
                |s| s.len() == 1,
            )
            .await?;
            ensure!(states == ["idle_in_transaction"], "{states:?}");

            // Still connected, still on its backend, transaction intact.
            ensure!(in_tx.pid("still-in-tx").await? == pid);
            in_tx.run("COMMIT").await?;
            let log = wait_for_logged(&context, "COMMIT").await?;
            ensure!(pids_that_ran(&log, "COMMIT") == [pid]);
            in_tx.close().await;
            Ok(())
        },
    )
    .await
}
