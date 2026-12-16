//! Replica health checks and failover against real Postgres instances. Failures are real:
//! a replica container killed (`docker stop -t 0`), frozen (`docker pause`), restarted, or a
//! backend terminated with `pg_terminate_backend`.
//!
//! Health checks run every second (fixed); every wait polls `SHOW REPLICAS` or the pool
//! counters with a deadline, never the clock.

use anyhow::{ensure, Context, Result};

use super::setup::{
    admin::{self, ReplicaRow},
    client::GatewayClient,
    config::{with_pool_config, SINGLE_PRIMARY},
    replicas::{
        instances_that_ran, pool_at, routing_config, terminate_on, terminate_sleeping,
        wait_until_ran_on, who_answers, PRIMARY, WHO,
    },
    runner,
    test_context::TestContext,
    wait::{wait_for_pool, wait_until},
};
use hcl::Value;

async fn replica(context: &TestContext, index: usize) -> Result<ReplicaRow> {
    admin::replicas(&context.gateway)
        .await?
        .into_iter()
        .find(|r| r.replica == index as i64)
        .with_context(|| format!("SHOW REPLICAS has no replica {index}"))
}

async fn wait_for_replica(
    context: &TestContext,
    index: usize,
    what: &str,
    want: impl Fn(&ReplicaRow) -> bool,
) -> Result<ReplicaRow> {
    wait_until(what, || replica(context, index), want).await
}

// ── health checks ──────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn show_replicas_reports_every_replica_healthy_and_checked() -> Result<()> {
    let config = routing_config(&["replica0", "replica1"], &[])?;
    runner::run_with_replicas(
        "show_replicas_reports_every_replica_healthy_and_checked",
        &config,
        2,
        |context| async move {
            // No client needed: checks start with the gateway, every second.
            for index in 0..2 {
                let row =
                    wait_for_replica(&context, index, "checked a few times", |r| r.checks >= 3)
                        .await?;
                ensure!(
                    row.healthy && row.failures == 0 && row.last_error.is_none(),
                    "{row:?}"
                );
            }
            // Postgres: the probe's query reaches each replica, from one reused connection. Container
            // logs arrive asynchronously, so poll until they have caught up with the counter.
            for replica in &context.replicas {
                let probes = wait_until(
                    "probe statements logged",
                    || async {
                        Ok(replica
                            .statements()
                            .await?
                            .iter()
                            .filter(|s| s.sql == "SELECT 1")
                            .map(|s| s.pid)
                            .collect::<Vec<i32>>())
                    },
                    |pids| pids.len() >= 3,
                )
                .await?;
                ensure!(
                    probes.iter().all(|pid| *pid == probes[0]),
                    "one probe connection: {probes:?}"
                );
            }
            // The primary is not probed.
            ensure!(!context
                .postgres
                .statements()
                .await?
                .iter()
                .any(|s| s.sql == "SELECT 1"));
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn killed_replica_is_marked_down_and_reads_move_to_the_other_replica() -> Result<()> {
    let config = routing_config(&["replica0", "replica1"], &[])?;
    runner::run_with_replicas(
        "killed_replica_is_marked_down_and_reads_move_to_the_other_replica",
        &config,
        2,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            // Nothing running: reads go to replica0 and leave an idle connection there.
            ensure!(who_answers(&client, "before").await? == "replica0");
            wait_until(
                "replica0 connection idle",
                || pool_at(&context, "replica[0]"),
                |p| p.idle == 1,
            )
            .await?;

            context.replicas[0].stop().await?;
            let down = wait_for_replica(&context, 0, "replica0 down", |r| !r.healthy).await?;
            ensure!(down.failures >= 1 && down.last_error.is_some(), "{down:?}");
            ensure!(replica(&context, 1).await?.healthy, "replica1 unaffected");

            // Its pooled connection is gone (closed when marked down, or swept as dead).
            let pool = wait_until(
                "replica0 pool emptied",
                || pool_at(&context, "replica[0]"),
                |p| p.idle == 0,
            )
            .await?;
            ensure!(pool.closed_replica_down + pool.closed_dead == 1, "{pool:?}");

            // Reads now go to replica1, without a single client error.
            for i in 0..3 {
                let tag = format!("after-{i}");
                ensure!(who_answers(&client, &tag).await? == "replica1", "{tag}");
            }
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn reads_use_the_primary_while_every_replica_is_down() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "reads_use_the_primary_while_every_replica_is_down",
        &config,
        1,
        |context| async move {
            context.replicas[0].stop().await?;
            wait_for_replica(&context, 0, "replica0 down", |r| !r.healthy).await?;

            let client = GatewayClient::connect(&context).await?;
            ensure!(who_answers(&client, "no-replica").await? == PRIMARY);
            ensure!(
                instances_that_ran(&context, &format!("SELECT {WHO}, 'no-replica'")).await?
                    == [PRIMARY]
            );
            // The down replica isn't even tried: no connection attempt, no retry.
            let pool = pool_at(&context, "replica[0]").await?;
            ensure!(
                pool.connections_opened == 0 && pool.login_failures == 0,
                "{pool:?}"
            );
            ensure!(replica(&context, 0).await?.read_retries == 0);
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn replica_that_comes_back_gets_reads_again() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "replica_that_comes_back_gets_reads_again",
        &config,
        1,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            ensure!(who_answers(&client, "before").await? == "replica0");

            context.replicas[0].stop().await?;
            wait_for_replica(&context, 0, "replica0 down", |r| !r.healthy).await?;
            ensure!(who_answers(&client, "while-down").await? == PRIMARY);

            // Same server, same data directory, same name on the network.
            context.replicas[0].start_again().await?;
            let up = wait_for_replica(&context, 0, "replica0 up again", |r| r.healthy).await?;
            // The error that took it down is kept for diagnosis.
            ensure!(up.last_error.is_some(), "{up:?}");

            ensure!(who_answers(&client, "after").await? == "replica0");
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn hung_replica_is_marked_down_by_the_check_timeout() -> Result<()> {
    let config = routing_config(&["replica0", "replica1"], &[])?;
    runner::run_with_replicas(
        "hung_replica_is_marked_down_by_the_check_timeout",
        &config,
        2,
        |context| async move {
            wait_for_replica(&context, 0, "replica0 checked", |r| {
                r.checks >= 1 && r.healthy
            })
            .await?;

            // Frozen: connections stay open, nothing answers. Only a timeout can tell.
            context.replicas[0].pause().await?;
            let down = wait_for_replica(&context, 0, "replica0 down", |r| !r.healthy).await?;
            ensure!(
                down.last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("timed out")),
                "{down:?}"
            );

            let client = GatewayClient::connect(&context).await?;
            ensure!(who_answers(&client, "while-hung").await? == "replica1");

            context.replicas[0].unpause().await?;
            wait_for_replica(&context, 0, "replica0 up again", |r| r.healthy).await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}

// ── dead connections and in-flight failover ────────────────────────────────────────────

#[tokio::test]
async fn terminated_idle_connection_is_discarded_and_the_next_read_uses_a_fresh_one() -> Result<()>
{
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "terminated_idle_connection_is_discarded_and_the_next_read_uses_a_fresh_one",
        &config,
        1,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let rows = client
                .run(&format!("SELECT {WHO}, pg_backend_pid(), 'first'"))
                .await?;
            ensure!(rows[0][0].as_deref() == Some("replica0"));
            let pid = rows[0][1].clone().context("pid")?;
            wait_until(
                "connection idle",
                || pool_at(&context, "replica[0]"),
                |p| p.idle == 1,
            )
            .await?;

            // Postgres ends that backend (it sends a FATAL and closes the socket).
            let direct =
                GatewayClient::connect_to(&context.replicas[0].connection_string()).await?;
            direct
                .run(&format!("SELECT pg_terminate_backend({pid})"))
                .await?;
            direct.close().await;

            // The gateway notices the dead idle connection on its own and discards it.
            let pool = wait_until(
                "dead connection swept",
                || pool_at(&context, "replica[0]"),
                |p| p.closed_dead == 1,
            )
            .await?;
            ensure!(pool.idle == 0, "{pool:?}");
            // The replica itself is fine: still healthy.
            ensure!(replica(&context, 0).await?.healthy);

            let rows = client
                .run(&format!("SELECT {WHO}, pg_backend_pid(), 'second'"))
                .await?;
            ensure!(rows[0][0].as_deref() == Some("replica0"));
            ensure!(
                rows[0][1].as_deref() != Some(pid.as_str()),
                "a fresh connection"
            );
            ensure!(pool_at(&context, "replica[0]").await?.connections_opened == 2);
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn read_whose_replica_connection_dies_mid_query_is_retried_on_another_instance() -> Result<()>
{
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "read_whose_replica_connection_dies_mid_query_is_retried_on_another_instance",
        &config,
        1,
        |context| async move {
            const SQL: &str = "SELECT current_setting('cluster_name'), pg_sleep(2), 'mid-query'";
            let client = GatewayClient::connect(&context).await?;
            let read = tokio::spawn(async move {
                let result = client.run(SQL).await;
                client.close().await;
                result
            });

            // Kill the backend while it sleeps: the client has received nothing yet (the one row
            // is only sent when the query finishes).
            terminate_on(
                &context,
                0,
                "SELECT current_setting('cluster_name'), pg_sleep(2)",
            )
            .await?;

            // The client gets a normal answer, from the primary, and never sees the failure.
            let rows = read.await?.context("read must succeed after failover")?;
            ensure!(rows[0][0].as_deref() == Some(PRIMARY), "{rows:?}");
            let row = replica(&context, 0).await?;
            ensure!(row.read_retries == 1, "{row:?}");
            // Postgres: started on the replica, completed on the primary.
            wait_until_ran_on(&context, SQL, &[PRIMARY, "replica0"]).await?;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn read_that_already_returned_data_is_not_retried() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "read_that_already_returned_data_is_not_retried",
        &config,
        1,
        |context| async move {
            // Many rows are sent (Postgres flushes its output buffer as it fills), then the last row
            // sleeps. Once the client has data, replaying the query elsewhere could duplicate rows,
            // so the failure must reach the client. Rows arrive before the FATAL on the same socket.
            let client = GatewayClient::connect(&context).await?;
            let read = tokio::spawn(async move {
                let result = client
                    .run(
                        "SELECT x, CASE WHEN x = 100000 THEN pg_sleep(30) END \
                     FROM generate_series(1, 100000) AS x",
                    )
                    .await;
                client.close().await;
                result
            });
            terminate_on(&context, 0, "SELECT x, CASE").await?;

            ensure!(read.await?.is_err(), "the client sees the failure");
            ensure!(replica(&context, 0).await?.read_retries == 0);
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn write_whose_connection_dies_is_not_retried() -> Result<()> {
    // No replicas: a primary connection dying under a statement is reported, never replayed.
    let config = with_pool_config(SINGLE_PRIMARY, &[("pool_mode", Value::from("transaction"))])?;
    runner::run(
        "write_whose_connection_dies_is_not_retried",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("CREATE TABLE writes (id int)").await?;
            let write = tokio::spawn(async move {
                let result = client
                    .run("INSERT INTO writes SELECT 1 FROM pg_sleep(30)")
                    .await;
                client.close().await;
                result
            });
            terminate_sleeping(&context.postgres.connection_string(), "INSERT INTO writes").await?;
            ensure!(write.await?.is_err(), "the client sees the failure");
            let direct = GatewayClient::connect_to(&context.postgres.connection_string()).await?;
            let count = direct.run("SELECT count(*) FROM writes").await?;
            ensure!(
                count[0][0].as_deref() == Some("0"),
                "not replayed: {count:?}"
            );
            direct.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn terminated_idle_primary_connection_is_discarded_too() -> Result<()> {
    // Dead-connection detection is not replica-specific.
    let config = with_pool_config(SINGLE_PRIMARY, &[("pool_mode", Value::from("transaction"))])?;
    runner::run(
        "terminated_idle_primary_connection_is_discarded_too",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let pid = client.pid("first").await?;
            wait_for_pool(&context, "idle", |p| p.idle == 1 && p.active == 0).await?;
            let direct = GatewayClient::connect_to(&context.postgres.connection_string()).await?;
            direct
                .run(&format!("SELECT pg_terminate_backend({pid})"))
                .await?;
            direct.close().await;

            let pool =
                wait_for_pool(&context, "dead connection swept", |p| p.closed_dead == 1).await?;
            ensure!(pool.idle == 0, "{pool:?}");
            ensure!(
                client.pid("second").await? != pid,
                "the client just works, on a fresh connection"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}
