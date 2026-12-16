//! SET tracking in transaction mode against a real Postgres: a client's settings follow it
//! to whichever server connection it gets, a connection already carrying them is preferred,
//! and nothing a client sets ever reaches another client.
//!
//! Checked from the client (`SHOW` / `current_setting`), the gateway (`settings_matched`,
//! `settings_applied` in `SHOW POOLS`) and Postgres (which backend ran the gateway's
//! `SET`/`RESET`/`DISCARD`).

use anyhow::{ensure, Context, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{tagged, GatewayClient},
    config::{with_pool_config, SINGLE_PRIMARY},
    pg_log::{pids_that_ran, position, LoggedStatement},
    replicas::{routing_config, wait_until_ran_on},
    runner,
    wait::{wait_for_logged, wait_for_pool},
};

fn transaction_mode(pool_size: i64) -> Result<String> {
    with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("transaction")),
            ("pool_size", Value::from(pool_size)),
            // Keep every connection idle in the pool (the fixture's max_idle is 1).
            ("max_idle", Value::from(pool_size)),
            ("query_wait_timeout_seconds", Value::from(2)),
        ],
    )
}

fn count(log: &[LoggedStatement], pid: i32, sql: &str) -> usize {
    log.iter().filter(|s| s.pid == pid && s.sql == sql).count()
}

#[tokio::test]
async fn set_follows_the_client_to_another_server_connection() -> Result<()> {
    runner::run(
        "set_follows_the_client_to_another_server_connection",
        &transaction_mode(2)?,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            let first = a.pid("a-first").await?;
            a.run("SET application_name = 'from_a'").await?;

            // b takes that connection (the only idle one) and keeps it inside a transaction.
            b.run("BEGIN").await?;
            ensure!(b.pid("b-holds").await? == first);
            ensure!(
                b.show("application_name").await? != "from_a",
                "b must not see a's setting"
            );

            // a's next statement needs a new connection: the gateway sets it up first.
            let second = a.pid("a-second").await?;
            ensure!(second != first);
            ensure!(
                a.show("application_name").await? == "from_a",
                "a keeps its setting"
            );

            // Postgres: the gateway ran a's SET on the new backend before a's statement, and reset
            // the old one before b used it.
            let log = wait_for_logged(&context, &tagged("a-second")).await?;
            let applied = position(&log, 0, second, "SET application_name = 'from_a'")
                .context("SET applied")?;
            ensure!(position(&log, applied, second, &tagged("a-second")).is_some());
            let reset = position(&log, 0, first, "RESET ALL").context("RESET for b")?;
            ensure!(position(&log, reset, first, &tagged("b-holds")).is_some());
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(state.settings_applied == 2, "{state:?}");

            b.run("COMMIT").await?;
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn idle_connection_with_the_same_settings_is_preferred() -> Result<()> {
    runner::run(
        "idle_connection_with_the_same_settings_is_preferred",
        &transaction_mode(2)?,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            // Two connections: x (a's, held in a transaction) and y (b's).
            a.run("BEGIN").await?;
            let x = a.pid("a-on-x").await?;
            let y = b.pid("b-on-y").await?;
            ensure!(x != y);
            a.run("COMMIT").await?;
            // x is now the most recently released. a sets something on it.
            a.run("SET application_name = 'from_a'").await?;
            wait_for_pool(&context, "both idle", |p| p.idle == 2 && p.active == 0).await?;

            // b (no settings) gets the clean connection y, though x was released more recently;
            // a gets x back, which already carries its setting: nothing is applied.
            ensure!(
                b.pid("b-again").await? == y,
                "b prefers the clean connection"
            );
            ensure!(a.pid("a-again").await? == x, "a prefers its own settings");
            ensure!(a.show("application_name").await? == "from_a");

            let state = admin::pool_state(&context.gateway).await?;
            ensure!(
                state.settings_applied == 0,
                "nothing needed applying: {state:?}"
            );
            ensure!(state.settings_matched >= 2, "{state:?}");
            let log = wait_for_logged(&context, &tagged("a-again")).await?;
            ensure!(
                count(&log, x, "SET application_name = 'from_a'") == 1,
                "only a's own SET"
            );
            ensure!(pids_that_ran(&log, "RESET ALL").is_empty());
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn reset_all_clears_the_tracked_settings() -> Result<()> {
    runner::run(
        "reset_all_clears_the_tracked_settings",
        &transaction_mode(1)?,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            a.run("SET application_name = 'from_a'").await?;
            a.run("SET statement_timeout = 5000").await?;
            a.run("RESET statement_timeout").await?;
            ensure!(a.show("statement_timeout").await? == "0");
            a.run("RESET ALL").await?;
            // Nothing left to clean up for b: no gateway-run reset.
            ensure!(b.show("application_name").await? != "from_a");
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(state.settings_applied == 0, "{state:?}");
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn failed_set_is_not_tracked() -> Result<()> {
    runner::run(
        "failed_set_is_not_tracked",
        &transaction_mode(1)?,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let pid = a.pid("a").await?;
            ensure!(a
                .run("SET statement_timeout = 'not a duration'")
                .await
                .is_err());
            ensure!(a.show("statement_timeout").await? == "0");
            let b = GatewayClient::connect(&context).await?;
            ensure!(b.pid("b").await? == pid);
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(
                state.settings_applied == 0,
                "nothing was recorded: {state:?}"
            );
            let log = wait_for_logged(&context, &tagged("b")).await?;
            ensure!(
                pids_that_ran(&log, "DISCARD ALL").is_empty(),
                "the connection was not marked unknown"
            );
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn set_inside_a_transaction_is_discarded_before_another_client() -> Result<()> {
    runner::run(
        "set_inside_a_transaction_is_discarded_before_another_client",
        &transaction_mode(1)?,
        |context| async move {
            // Not followed (it only lasts if the block commits), so the connection's state is
            // unknown and is wiped before anyone else uses it.
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            a.run("BEGIN").await?;
            let pid = a.pid("a-in-tx").await?;
            a.run("SET application_name = 'in_tx'").await?;
            a.run("COMMIT").await?;
            ensure!(b.pid("b").await? == pid);
            ensure!(b.show("application_name").await? != "in_tx");
            let log = wait_for_logged(&context, &tagged("b")).await?;
            let commit = position(&log, 0, pid, "COMMIT").context("COMMIT")?;
            let discard =
                position(&log, commit, pid, "DISCARD ALL").context("DISCARD ALL after COMMIT")?;
            ensure!(position(&log, discard, pid, &tagged("b")).is_some());
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn set_role_never_reaches_another_client() -> Result<()> {
    runner::run(
        "set_role_never_reaches_another_client",
        &transaction_mode(1)?,
        |context| async move {
            let direct = GatewayClient::connect_to(&context.postgres.connection_string()).await?;
            direct.run("CREATE ROLE reporting_role").await?;
            direct.close().await;

            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            // SET ROLE changes identity: never tracked or carried over. Within one transaction it
            // works as usual.
            a.run("BEGIN").await?;
            a.run("SET ROLE reporting_role").await?;
            let inside = a.run("SELECT current_user, 'a-inside'").await?;
            ensure!(
                inside[0][0].as_deref() == Some("reporting_role"),
                "{inside:?}"
            );
            a.run("COMMIT").await?;

            // The connection is wiped before reuse: neither b nor a's next statement keep the role.
            let as_b = b.run("SELECT current_user, 'b'").await?;
            ensure!(
                as_b[0][0].as_deref() == Some("ats1999"),
                "identity must not leak: {as_b:?}"
            );
            let as_a = a.run("SELECT current_user, 'a-after'").await?;
            ensure!(as_a[0][0].as_deref() == Some("ats1999"), "{as_a:?}");
            let log = wait_for_logged(&context, "SELECT current_user, 'b'").await?;
            ensure!(!pids_that_ran(&log, "DISCARD ALL").is_empty());
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn extended_protocol_set_does_not_leak() -> Result<()> {
    runner::run(
        "extended_protocol_set_does_not_leak",
        &transaction_mode(1)?,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            // One round trip (unnamed statement): Parse/Bind/Execute/Sync.
            a.inner()
                .query_typed("SET application_name = 'ext'", &[])
                .await?;
            ensure!(b.show("application_name").await? != "ext");
            let log = wait_for_logged(&context, "SHOW application_name").await?;
            ensure!(
                !pids_that_ran(&log, "DISCARD ALL").is_empty(),
                "unknown state wiped"
            );
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn session_mode_is_unaffected() -> Result<()> {
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("session")),
            ("pool_size", Value::from(1)),
        ],
    )?;
    runner::run(
        "session_mode_is_unaffected",
        &config,
        |context| async move {
            // Session mode pins one connection per client and resets it on release; the gateway
            // doesn't track or apply settings.
            let a = GatewayClient::connect(&context).await?;
            a.run("SET application_name = 'session_a'").await?;
            ensure!(a.show("application_name").await? == "session_a");
            a.close().await;
            wait_for_pool(&context, "released", |p| p.idle == 1).await?;
            let b = GatewayClient::connect(&context).await?;
            ensure!(b.show("application_name").await? != "session_a");
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(
                state.settings_applied == 0 && state.settings_matched == 0,
                "{state:?}"
            );
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn settings_follow_reads_to_a_replica() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "settings_follow_reads_to_a_replica",
        &config,
        1,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("SET application_name = 'reporting'").await?;
            // A read, routed to the replica: the gateway applies the setting there first.
            let rows = client
                .run("SELECT current_setting('cluster_name'), current_setting('application_name')")
                .await?;
            ensure!(rows[0][0].as_deref() == Some("replica0"), "{rows:?}");
            ensure!(rows[0][1].as_deref() == Some("reporting"), "{rows:?}");
            // The gateway applied it on the replica (the client's own SET ran on the primary).
            wait_until_ran_on(
                &context,
                "SET application_name = 'reporting'",
                &["postgres", "replica0"],
            )
            .await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}
