//! The gateway's admin console (`dbname=pg_gateway`): its own view of pools and clients.

use anyhow::{Context, Result};
use tokio_postgres::{NoTls, SimpleQueryMessage};

use super::gateway::TestGateway;

/// Rows of one admin query (simple protocol only, like PgBouncer's console).
pub async fn rows(gateway: &TestGateway, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    rows_at(&gateway.admin_connection_string(), sql).await
}

/// [`rows`] through any connection string (e.g. a custom `admin_database` name).
pub async fn rows_at(connection_string: &str, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    let (client, connection) = tokio_postgres::connect(connection_string, NoTls)
        .await
        .context("connect to admin console")?;
    let task = tokio::spawn(connection);
    let mut out = Vec::new();
    for message in client
        .simple_query(sql)
        .await
        .with_context(|| format!("admin: {sql}"))?
    {
        if let SimpleQueryMessage::Row(row) = message {
            out.push(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_string))
                    .collect(),
            );
        }
    }
    drop(client);
    task.abort();
    Ok(out)
}

/// Server connections of the `pg_gateway_test` primary pool, as the gateway counts them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolState {
    pub active: i64,
    pub idle: i64,
    pub waiting: i64,
    pub wait_timeouts: i64,
    pub connections_opened: i64,
    pub closed_in_transaction: i64,
    pub closed_check_failed: i64,
    pub checkouts: i64,
    pub login_failures: i64,
    pub closed_dead: i64,
    pub closed_replica_down: i64,
    pub settings_matched: i64,
    pub settings_applied: i64,
}

pub async fn pool_state(gateway: &TestGateway) -> Result<PoolState> {
    pool_state_for(gateway, None).await
}

/// [`pool_state`] of one user's pool (`None`: the only pool, for single-user fixtures).
pub async fn pool_state_for(gateway: &TestGateway, user: Option<&str>) -> Result<PoolState> {
    pool_state_at(gateway, user, "primary").await
}

/// Pool state on one instance: `target` is `primary` or `replica[<i>]`.
pub async fn pool_state_at(
    gateway: &TestGateway,
    user: Option<&str>,
    target: &str,
) -> Result<PoolState> {
    let user_filter = user
        .map(|u| format!(" AND user = '{u}'"))
        .unwrap_or_default();
    let rows = rows(
        gateway,
        &format!(
            "SELECT active_count, idle_count, waiting_count, wait_timeouts, connections_opened, \
             closed_in_transaction, closed_check_failed, checkouts, login_failures, closed_dead, \
             closed_replica_down, settings_matched, settings_applied \
             FROM pools WHERE database = 'pg_gateway_test' AND target = '{target}'{user_filter}"
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        // The pool is created on first use.
        return Ok(PoolState::default());
    };
    let n = |i: usize| -> Result<i64> {
        row[i]
            .as_deref()
            .unwrap_or("0")
            .parse()
            .context("numeric pool column")
    };
    Ok(PoolState {
        active: n(0)?,
        idle: n(1)?,
        waiting: n(2)?,
        wait_timeouts: n(3)?,
        connections_opened: n(4)?,
        closed_in_transaction: n(5)?,
        closed_check_failed: n(6)?,
        checkouts: n(7)?,
        login_failures: n(8)?,
        closed_dead: n(9)?,
        closed_replica_down: n(10)?,
        settings_matched: n(11)?,
        settings_applied: n(12)?,
    })
}

/// States of the clients connected to `pg_gateway_test` (`idle`, `active`, `waiting`,
/// `idle_in_transaction`), sorted.
pub async fn client_states(gateway: &TestGateway) -> Result<Vec<String>> {
    let rows = rows(
        gateway,
        "SELECT state FROM clients WHERE database = 'pg_gateway_test' ORDER BY state",
    )
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect())
}

/// One row of `SHOW REPLICAS` for `pg_gateway_test`.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplicaRow {
    pub replica: i64,
    pub healthy: bool,
    pub checks: i64,
    pub failures: i64,
    pub read_retries: i64,
    pub last_error: Option<String>,
}

pub async fn replicas(gateway: &TestGateway) -> Result<Vec<ReplicaRow>> {
    let rows = rows(
        gateway,
        "SELECT replica, healthy, checks, failures, read_retries, last_error FROM replicas \
         WHERE database = 'pg_gateway_test' ORDER BY replica",
    )
    .await?;
    rows.into_iter()
        .map(|row| {
            let n = |i: usize| -> Result<i64> {
                row[i]
                    .as_deref()
                    .unwrap_or("0")
                    .parse()
                    .context("numeric replicas column")
            };
            Ok(ReplicaRow {
                replica: n(0)?,
                healthy: n(1)? == 1,
                checks: n(2)?,
                failures: n(3)?,
                read_retries: n(4)?,
                last_error: row[5].clone(),
            })
        })
        .collect()
}

/// One row of `SHOW TRAFFIC`.
#[derive(Debug, Clone, PartialEq)]
pub struct TrafficRow {
    pub scope: String,
    pub name: String,
    pub active: i64,
    pub admitted: i64,
    pub waited: i64,
    pub rejected: i64,
    pub shadowed: i64,
}

/// `SHOW TRAFFIC` rows, in the gateway's order (classes as configured, then users).
pub async fn traffic(gateway: &TestGateway) -> Result<Vec<TrafficRow>> {
    let rows = rows(
        gateway,
        "SELECT scope, name, active, admitted, waited, rejected, shadowed FROM traffic ORDER BY rowid",
    )
    .await?;
    rows.into_iter()
        .map(|row| {
            let n = |i: usize| -> Result<i64> {
                row[i]
                    .as_deref()
                    .unwrap_or("0")
                    .parse()
                    .context("numeric traffic column")
            };
            Ok(TrafficRow {
                scope: row[0].clone().unwrap_or_default(),
                name: row[1].clone().unwrap_or_default(),
                active: n(2)?,
                admitted: n(3)?,
                waited: n(4)?,
                rejected: n(5)?,
                shadowed: n(6)?,
            })
        })
        .collect()
}

/// The `SHOW TRAFFIC` row for `scope` (`user` / `class`) and `name`.
pub async fn traffic_row(gateway: &TestGateway, scope: &str, name: &str) -> Result<TrafficRow> {
    traffic(gateway)
        .await?
        .into_iter()
        .find(|r| r.scope == scope && r.name == name)
        .with_context(|| format!("SHOW TRAFFIC has no {scope} `{name}`"))
}
