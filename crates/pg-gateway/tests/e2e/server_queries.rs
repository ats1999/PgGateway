//! Queries the gateway itself runs on server connections: `connect_query`,
//! `server_reset_query_always`, and `server_check_query` gated by `server_check_delay`.
//! Postgres' statement log shows what actually ran, on which backend, in which order.

use std::collections::HashSet;

use anyhow::{ensure, Context, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{direct, tagged, GatewayClient},
    config::{with_pool_config, SINGLE_PRIMARY},
    pg_log::{pids_that_ran, position},
    runner,
    test_context::TestContext,
    wait::{wait_for_logged, wait_for_pool, wait_until},
};

// ── connect_query ──────────────────────────────────────────────────────────────────────

const CONNECT_QUERY: &str = "SET application_name = 'set-by-connect-query'";

#[tokio::test]
async fn connect_query_runs_once_on_every_new_server_connection() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("pool_size", Value::from(2)),
            ("connect_query", Value::from(CONNECT_QUERY)),
        ],
    )?;
    runner::run(
        "connect_query_runs_once_on_every_new_server_connection",
        &config,
        |context| async move {
            // Two concurrent clients: two new server connections, each set up by connect_query.
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            let pid_a = a.pid("a").await?;
            let pid_b = b.pid("b").await?;
            ensure!(pid_a != pid_b);
            ensure!(a.show("application_name").await? == "set-by-connect-query");
            ensure!(b.show("application_name").await? == "set-by-connect-query");

            // A reused connection is not new: no second run.
            a.close().await;
            wait_for_pool(&context, "a's connection pooled", |p| p.idle == 1).await?;
            let c = GatewayClient::connect(&context).await?;
            ensure!(c.pid("c").await? == pid_a, "c reuses a's connection");

            let state = admin::pool_state(&context.gateway).await?;
            ensure!(state.connections_opened == 2, "{state:?}");
            let log = wait_for_logged(&context, &tagged("c")).await?;
            let ran_on = pids_that_ran(&log, CONNECT_QUERY);
            ensure!(ran_on.len() == 2, "once per connection: {ran_on:?}");
            ensure!(
                ran_on.iter().copied().collect::<HashSet<_>>() == HashSet::from([pid_a, pid_b]),
                "{ran_on:?}"
            );
            // It ran before the client's first statement on that connection.
            let setup = position(&log, 0, pid_a, CONNECT_QUERY).context("connect_query on a")?;
            ensure!(position(&log, setup, pid_a, &tagged("a")).is_some());

            b.close().await;
            c.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn failing_connect_query_is_ignored_and_the_connection_is_used() -> Result<()> {
    const FAILING: &str = "SELECT no_such_column_in_connect_query";
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_size", Value::from(1)),
            ("connect_query", Value::from(FAILING)),
        ],
    )?;
    runner::run(
        "failing_connect_query_is_ignored_and_the_connection_is_used",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let pid = client.pid("after-failed-connect-query").await?;
            // The connection is healthy and not inside an aborted transaction.
            ensure!(client.run("SELECT 1").await?[0][0].as_deref() == Some("1"));

            let log = wait_for_logged(&context, &tagged("after-failed-connect-query")).await?;
            ensure!(
                pids_that_ran(&log, FAILING) == [pid],
                "the failing query ran on the client's backend"
            );
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(
                state.connections_opened == 1 && state.active == 1,
                "{state:?}"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn connect_query_runs_on_connections_opened_by_warm_up() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("pool_size", Value::from(1)),
            ("min_pool_size", Value::from(1)),
            ("connect_query", Value::from(CONNECT_QUERY)),
        ],
    )?;
    runner::run(
        "connect_query_runs_on_connections_opened_by_warm_up",
        &config,
        |context| async move {
            // No client has connected: min_pool_size opens the connection in the background.
            let state = wait_for_pool(&context, "warmed up", |p| p.idle == 1).await?;
            ensure!(state.connections_opened == 1, "{state:?}");
            let log = wait_for_logged(&context, CONNECT_QUERY).await?;
            let warm_pid = pids_that_ran(&log, CONNECT_QUERY);
            ensure!(warm_pid.len() == 1, "{warm_pid:?}");

            let client = GatewayClient::connect(&context).await?;
            ensure!(
                client.pid("client").await? == warm_pid[0],
                "the client gets the warmed connection"
            );
            ensure!(client.show("application_name").await? == "set-by-connect-query");
            client.close().await;
            Ok(())
        },
    )
    .await
}

// ── server_reset_query_always ──────────────────────────────────────────────────────────

#[tokio::test]
async fn server_reset_query_always_resets_session_state_in_transaction_mode() -> Result<()> {
    // Mirror of pool_mode::transaction_mode_does_not_reset_session_state_between_clients.
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("transaction")),
            ("pool_size", Value::from(1)),
            ("server_reset_query_always", Value::from(true)),
        ],
    )?;
    runner::run(
        "server_reset_query_always_resets_session_state_in_transaction_mode",
        &config,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;

            let pid = a.pid("a").await?;
            a.run("SET application_name = 'from_a'").await?;
            ensure!(b.pid("b").await? == pid, "pool_size = 1: same backend");
            ensure!(
                b.show("application_name").await? != "from_a",
                "SET must not leak to the next client"
            );

            // Postgres ran the reset on that backend between a's SET and b's statement.
            let log = wait_for_logged(&context, &tagged("b")).await?;
            let set = position(&log, 0, pid, "SET application_name = 'from_a'")
                .context("SET not logged")?;
            let reset = position(&log, set, pid, "DISCARD ALL")
                .context("DISCARD ALL must follow the SET")?;
            ensure!(position(&log, reset, pid, &tagged("b")).is_some());

            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

// ── server_check_delay ─────────────────────────────────────────────────────────────────

const CHECK_QUERY: &str = "SELECT 'pg-gateway-server-check'";

#[tokio::test]
async fn server_check_delay_skips_the_check_for_a_recently_used_connection() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("pool_size", Value::from(1)),
            ("server_check_query", Value::from(CHECK_QUERY)),
            ("server_check_delay_seconds", Value::from(3600)),
        ],
    )?;
    runner::run(
        "server_check_delay_skips_the_check_for_a_recently_used_connection",
        &config,
        |context| async move {
            let first = GatewayClient::connect(&context).await?;
            let pid = first.pid("first").await?;
            first.close().await;
            wait_for_pool(&context, "released", |p| p.active == 0 && p.idle == 1).await?;

            // Reused well within the delay: handed out without a check.
            let second = GatewayClient::connect(&context).await?;
            ensure!(second.pid("second").await? == pid);
            let log = wait_for_logged(&context, &tagged("second")).await?;
            ensure!(
                pids_that_ran(&log, CHECK_QUERY).is_empty(),
                "no check within server_check_delay"
            );
            second.close().await;
            Ok(())
        },
    )
    .await
}

/// Seconds Postgres says backend `pid` has been idle (from `pg_stat_activity.state_change`).
async fn idle_seconds(context: &TestContext, pid: i32) -> Result<f64> {
    let pg = direct(context).await?;
    let rows = pg
        .run(&format!(
            "SELECT extract(epoch FROM clock_timestamp() - state_change) FROM pg_stat_activity \
             WHERE pid = {pid} AND state = 'idle'"
        ))
        .await?;
    pg.close().await;
    Ok(rows
        .first()
        .and_then(|row| row[0].as_deref())
        .map(str::parse)
        .transpose()?
        .unwrap_or(0.0))
}

#[tokio::test]
async fn server_check_query_runs_on_reuse_after_server_check_delay() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("pool_size", Value::from(1)),
            ("server_check_query", Value::from(CHECK_QUERY)),
            ("server_check_delay_seconds", Value::from(1)),
        ],
    )?;
    runner::run(
        "server_check_query_runs_on_reuse_after_server_check_delay",
        &config,
        |context| async move {
            let first = GatewayClient::connect(&context).await?;
            let pid = first.pid("first").await?;
            first.close().await;
            wait_for_pool(&context, "released", |p| p.active == 0 && p.idle == 1).await?;

            // Wait for the effect, not the clock: Postgres reports the backend idle for longer than
            // the delay (with margin for the gateway marking it idle just after Postgres does).
            wait_until(
                "idle past server_check_delay",
                || idle_seconds(&context, pid),
                |s| *s >= 1.5,
            )
            .await?;

            let second = GatewayClient::connect(&context).await?;
            ensure!(
                second.pid("second").await? == pid,
                "a passing check keeps the connection"
            );
            let log = wait_for_logged(&context, &tagged("second")).await?;
            ensure!(
                pids_that_ran(&log, CHECK_QUERY) == [pid],
                "exactly one check, on the reused backend"
            );
            let check = position(&log, 0, pid, CHECK_QUERY).context("check")?;
            ensure!(
                position(&log, check, pid, &tagged("second")).is_some(),
                "check runs before the client's statement"
            );
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(
                state.connections_opened == 1 && state.closed_check_failed == 0,
                "{state:?}"
            );
            second.close().await;
            Ok(())
        },
    )
    .await
}
