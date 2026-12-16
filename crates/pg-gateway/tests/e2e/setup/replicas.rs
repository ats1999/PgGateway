//! Helpers for tests with replica instances (see `runner::run_with_replicas`).

use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use hcl::Value;

use super::{
    admin::{self, PoolState},
    client::GatewayClient,
    config::{hcl_value, with_pool_config, with_settings, SINGLE_PRIMARY},
    test_context::TestContext,
    wait::WAIT,
};

/// `cluster_name` of the primary (see `setup::postgres`).
pub const PRIMARY: &str = "postgres";
/// Which instance answered, as the client sees it.
pub const WHO: &str = "current_setting('cluster_name')";

/// Fixture with `replica_hosts` (`replica0`, …) in transaction mode (replicas need it), plus
/// `overrides` on the database's `pool_config`. Read routing is on whenever there are replicas.
pub fn routing_config(replica_hosts: &[&str], overrides: &[(&str, Value)]) -> Result<String> {
    let replicas = replica_hosts
        .iter()
        .map(|host| format!("{{ host = \"{host}\" }}"))
        .collect::<Vec<_>>()
        .join(", ");
    let config = with_settings(
        SINGLE_PRIMARY,
        &["databases", "pg_gateway_test"],
        &[("replicas", hcl_value(&format!("[{replicas}]"))?)],
    )?;
    let mut settings = vec![
        ("pool_mode", Value::from("transaction")),
        ("query_wait_timeout_seconds", Value::from(2)),
    ];
    settings.extend(overrides.iter().cloned());
    with_pool_config(&config, &settings)
}

/// Run `sql` on every instance directly (bypassing the gateway); replicas are read-only by
/// default, so the session turns that off first.
pub async fn on_every_instance(context: &TestContext, sql: &str) -> Result<()> {
    for instance in std::iter::once(&context.postgres).chain(&context.replicas) {
        let direct = GatewayClient::connect_to(&instance.connection_string()).await?;
        // Separate statements: one multi-statement query is a single implicit transaction that
        // has already started read-only.
        direct
            .run("SET default_transaction_read_only = off")
            .await?;
        direct.run(sql).await?;
        direct.close().await;
    }
    Ok(())
}

/// Which instance answered: `SELECT current_setting('cluster_name'), '<tag>'`.
/// Bounded by [`WAIT`]: a read routed to a hung replica fails the test instead of hanging it.
pub async fn who_answers(client: &GatewayClient, tag: &str) -> Result<String> {
    let rows = tokio::time::timeout(WAIT, client.run(&format!("SELECT {WHO}, '{tag}'")))
        .await
        .with_context(|| format!("read `{tag}` got no answer within {WAIT:?}"))??;
    rows.first().and_then(|r| r[0].clone()).context("no row")
}

/// Instance names (`postgres`, `replica<i>`) whose statement log contains exactly `sql`.
/// Waits until at least one has logged it.
pub async fn instances_that_ran(context: &TestContext, sql: &str) -> Result<Vec<String>> {
    let deadline = Instant::now() + WAIT;
    loop {
        let mut found = Vec::new();
        if context
            .postgres
            .statements()
            .await?
            .iter()
            .any(|s| s.sql == sql)
        {
            found.push(PRIMARY.to_string());
        }
        for (i, replica) in context.replicas.iter().enumerate() {
            if replica.statements().await?.iter().any(|s| s.sql == sql) {
                found.push(format!("replica{i}"));
            }
        }
        if !found.is_empty() {
            return Ok(found);
        }
        if Instant::now() > deadline {
            bail!("no instance logged `{sql}`");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Pool state of the fixture user on `target` (`primary` or `replica[<i>]`).
pub async fn pool_at(context: &TestContext, target: &str) -> Result<PoolState> {
    admin::pool_state_at(&context.gateway, None, target).await
}

/// Start `sql` (a long read) from `client` in the background; it holds a replica connection
/// until [`terminate_on`] ends it. Sent with the extended protocol, which the gateway never
/// replays elsewhere, so terminating it fails the query instead of failing it over.
pub fn hold(client: GatewayClient, sql: &'static str) -> tokio::task::JoinHandle<Result<()>> {
    tokio::spawn(async move {
        let result = client
            .inner()
            .query(sql, &[])
            .await
            .map(|_| ())
            .map_err(anyhow::Error::from);
        client.close().await;
        result
    })
}

/// End every backend on `replica` that is sleeping (`pg_sleep`) in a statement starting with
/// `prefix`; see [`terminate_sleeping`].
pub async fn terminate_on(context: &TestContext, replica: usize, prefix: &str) -> Result<()> {
    terminate_sleeping(&context.replicas[replica].connection_string(), prefix).await
}

/// Real backend termination from a direct connection to the instance at `connection_string`.
/// Polls until at least one backend was terminated: a statement the gateway has sent may not
/// have started on the server yet, and "sleeping" also means everything it output before the
/// sleep has been sent.
pub async fn terminate_sleeping(connection_string: &str, prefix: &str) -> Result<()> {
    let direct = GatewayClient::connect_to(connection_string).await?;
    let sql = format!(
        "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity \
         WHERE query LIKE '{}%' AND wait_event = 'PgSleep' AND pid <> pg_backend_pid()",
        prefix.replace('\'', "''")
    );
    let deadline = Instant::now() + WAIT;
    loop {
        let rows = direct.run(&sql).await?;
        if rows[0][0].as_deref().is_some_and(|n| n != "0") {
            break;
        }
        if Instant::now() > deadline {
            bail!("no backend sleeping in `{prefix}…` to terminate");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    direct.close().await;
    Ok(())
}

/// Wait until every instance in `expected` (`postgres`, `replica<i>`) has logged exactly `sql`
/// (container logs arrive asynchronously, so a statement can show up on one instance before
/// another). Returns all instances that ran it.
pub async fn wait_until_ran_on(
    context: &TestContext,
    sql: &str,
    expected: &[&str],
) -> Result<Vec<String>> {
    let deadline = Instant::now() + WAIT;
    loop {
        let ran = instances_that_ran(context, sql).await?;
        if expected
            .iter()
            .all(|instance| ran.iter().any(|r| r == instance))
        {
            return Ok(ran);
        }
        if Instant::now() > deadline {
            bail!("`{sql}` ran on {ran:?}, expected at least {expected:?}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
