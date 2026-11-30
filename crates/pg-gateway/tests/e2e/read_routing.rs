//! Read/write split (always on when a database has replicas) against a real primary and real
//! replica instances.
//!
//! Each replica is a real Postgres server started with `default_transaction_read_only = on`
//! (see `setup::postgres::TestPostgres::start_replica`): a write routed to it fails like on a
//! hot standby. It does not stream from the primary, so a row written on the primary is not
//! visible on a replica; tests create the tables they need on every instance.
//!
//! Where a statement ran is checked three ways:
//! - the client: `current_setting('cluster_name')` is the instance's host name
//!   (`postgres` for the primary, `replica<i>` for replicas);
//! - the gateway: admin console `pools` rows per target (`primary`, `replica[<i>]`);
//! - Postgres: each instance's statement log.

use anyhow::{ensure, Context, Result};

use super::setup::{
    admin,
    client::GatewayClient,
    config::{hcl_value, with_settings},
    replicas::{
        hold, instances_that_ran, on_every_instance, pool_at, routing_config, terminate_on,
        who_answers, PRIMARY, WHO,
    },
    runner,
    wait::wait_until,
};

// ── routing decisions ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn read_routing_sends_reads_to_a_replica_and_writes_to_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("read_routing_sends_reads_to_a_replica_and_writes_to_the_primary", &config, 1, |context| async move {
        on_every_instance(&context, "CREATE TABLE items (id int)").await?;
        let client = GatewayClient::connect(&context).await?;

        // A write: would fail on the read-only replica, so succeeding proves it hit the primary.
        client.run("INSERT INTO items VALUES (1)").await?;
        // A read: answered by the replica.
        ensure!(who_answers(&client, "read").await? == "replica0");
        // No replication in this setup, so the replica doesn't have the row. This is the
        // read-your-writes caveat of automatic routing, made visible.
        let count = client.run("SELECT count(*) FROM items").await?;
        ensure!(count[0][0].as_deref() == Some("0"), "read must come from the replica: {count:?}");

        // Postgres: each statement ran on exactly one instance, the right one.
        ensure!(instances_that_ran(&context, "INSERT INTO items VALUES (1)").await? == [PRIMARY]);
        ensure!(instances_that_ran(&context, &format!("SELECT {WHO}, 'read'")).await? == ["replica0"]);
        ensure!(instances_that_ran(&context, "SELECT count(*) FROM items").await? == ["replica0"]);

        // Gateway: a replica pool exists and served the reads.
        let replica = pool_at(&context, "replica[0]").await?;
        ensure!(replica.checkouts == 2 && replica.connections_opened == 1, "{replica:?}");
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn read_routing_keeps_a_whole_transaction_on_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("read_routing_keeps_a_whole_transaction_on_the_primary", &config, 1, |context| async move {
        let client = GatewayClient::connect(&context).await?;
        client.run("BEGIN").await?;
        ensure!(who_answers(&client, "inside-transaction").await? == PRIMARY, "reads inside a transaction stay with it");
        client.run("COMMIT").await?;
        // A transaction started with a read is still a transaction: BEGIN goes to the primary.
        client.run("BEGIN READ ONLY").await?;
        ensure!(who_answers(&client, "read-only-transaction").await? == PRIMARY);
        client.run("COMMIT").await?;

        ensure!(instances_that_ran(&context, &format!("SELECT {WHO}, 'inside-transaction'")).await? == [PRIMARY]);
        ensure!(pool_at(&context, "replica[0]").await?.checkouts == 0);
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn read_routing_sends_selects_that_may_write_to_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("read_routing_sends_selects_that_may_write_to_the_primary", &config, 1, |context| async move {
        on_every_instance(&context, "CREATE TABLE items (id int); CREATE SEQUENCE ids").await?;
        let client = GatewayClient::connect(&context).await?;

        // Each of these fails on a read-only standby, so success means the primary ran it.
        for sql in [
            "SELECT nextval('ids')",
            "SELECT * FROM items FOR UPDATE",
            "WITH added AS (INSERT INTO items VALUES (7) RETURNING id) SELECT id FROM added",
            "SELECT pg_advisory_lock(1), pg_advisory_unlock(1)",
        ] {
            client.run(sql).await.with_context(|| format!("`{sql}` must go to the primary"))?;
            ensure!(instances_that_ran(&context, sql).await? == [PRIMARY], "{sql}");
        }
        // Several statements in one query also stay on the primary.
        let rows = client.run(&format!("SELECT 1; SELECT {WHO}")).await?;
        ensure!(rows.last().and_then(|r| r[0].as_deref()) == Some(PRIMARY), "{rows:?}");
        ensure!(pool_at(&context, "replica[0]").await?.checkouts == 0);
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn primary_hint_in_a_comment_keeps_a_read_on_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("primary_hint_in_a_comment_keeps_a_read_on_the_primary", &config, 1, |context| async move {
        let client = GatewayClient::connect(&context).await?;

        // Simple protocol: block comment before or after, line comment, extra text around it.
        for (tag, sql) in [
            ("leading", format!("/* pg_gateway:primary */ SELECT {WHO}, 'leading'")),
            ("trailing", format!("SELECT {WHO}, 'trailing' /* pg_gateway:primary */")),
            ("line", format!("SELECT {WHO}, 'line' -- pg_gateway:primary")),
            ("with-other-text", format!("/* app=billing pg_gateway:primary */ SELECT {WHO}, 'with-other-text'")),
        ] {
            let rows = client.run(&sql).await?;
            ensure!(rows[0][0].as_deref() == Some(PRIMARY), "{tag}: {rows:?}");
            ensure!(instances_that_ran(&context, &sql).await? == [PRIMARY], "{tag}");
        }

        // Extended protocol (prepared statement): the hint is part of the parsed SQL, and the
        // statement's executions stay where it was prepared.
        let pg = client.inner();
        let hinted = pg.prepare(&format!("/* pg_gateway:primary */ SELECT {WHO}, 'prepared-hint'")).await?;
        for _ in 0..2 {
            ensure!(pg.query_one(&hinted, &[]).await?.get::<_, String>(0) == PRIMARY);
        }

        // Not hints: the same text in a string literal, or in another case. These are plain
        // reads and go to the replica.
        let literal = client.run(&format!("SELECT {WHO}, 'pg_gateway:primary'")).await?;
        ensure!(literal[0][0].as_deref() == Some("replica0"), "{literal:?}");
        let upper = client.run(&format!("/* PG_GATEWAY:PRIMARY */ SELECT {WHO}, 'upper'")).await?;
        ensure!(upper[0][0].as_deref() == Some("replica0"), "{upper:?}");

        // Gateway: only the two non-hint reads used the replica pool.
        let replica = pool_at(&context, "replica[0]").await?;
        ensure!(replica.checkouts == 2, "{replica:?}");
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn read_routing_routes_extended_protocol_queries_and_prepared_statements() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("read_routing_routes_extended_protocol_queries_and_prepared_statements", &config, 1, |context| async move {
        on_every_instance(&context, "CREATE TABLE items (id int)").await?;
        let client = GatewayClient::connect(&context).await?;
        let pg = client.inner();

        // Parse/Describe/Sync, then Bind/Execute/Sync on the same named statement: the
        // second leg must find the statement where it was prepared (the replica).
        let rows = pg.query(&format!("SELECT {WHO}"), &[]).await?;
        ensure!(rows[0].get::<_, String>(0) == "replica0");
        let statement = pg.prepare(&format!("SELECT {WHO}, 'prepared'")).await?;
        for _ in 0..3 {
            ensure!(pg.query_one(&statement, &[]).await?.get::<_, String>(0) == "replica0");
        }
        // A parameterised write goes to the primary, and so does its execution.
        ensure!(pg.execute("INSERT INTO items VALUES ($1)", &[&5_i32]).await? == 1);
        ensure!(instances_that_ran(&context, "INSERT INTO items VALUES ($1)").await? == [PRIMARY]);
        ensure!(instances_that_ran(&context, &format!("SELECT {WHO}, 'prepared'")).await? == ["replica0"]);
        client.close().await;
        Ok(())
    })
    .await
}

// ── replica selection: fewest active queries ──────────────────────────────────────────

#[tokio::test]
async fn reads_go_to_the_replica_with_the_fewest_active_queries() -> Result<()> {
    let config = routing_config(&["replica0", "replica1"], &[])?;
    runner::run_with_replicas("reads_go_to_the_replica_with_the_fewest_active_queries", &config, 2, |context| async move {
        let client = GatewayClient::connect(&context).await?;
        let who_and_pid = |tag: &'static str| {
            let client = &client;
            async move {
                let rows = client.run(&format!("SELECT {WHO}, pg_backend_pid(), '{tag}'")).await?;
                Ok::<_, anyhow::Error>((rows[0][0].clone().context("who")?, rows[0][1].clone().context("pid")?))
            }
        };

        // Nothing running anywhere: a tie, so the replica with an idle connection, and before
        // any exists, the first replica. Sequential reads keep reusing that one connection.
        let first = who_and_pid("idle-1").await?;
        ensure!(first.0 == "replica0", "{first:?}");
        ensure!(who_and_pid("idle-2").await? == first);
        ensure!(who_and_pid("idle-3").await? == first);

        // A long query occupies replica0: the next reads go to replica1 (0 active < 1).
        let a = hold(GatewayClient::connect(&context).await?, "SELECT pg_sleep(60), 'hold-a'");
        wait_until("replica0 running hold-a", || pool_at(&context, "replica[0]"), |p| p.active == 1).await?;
        ensure!(instances_that_ran(&context, "SELECT pg_sleep(60), 'hold-a'").await? == ["replica0"]);
        ensure!(who_and_pid("while-a").await?.0 == "replica1");

        // A second long query also goes to replica1, the less busy one: load is now 1 and 1.
        let b = hold(GatewayClient::connect(&context).await?, "SELECT pg_sleep(60), 'hold-b'");
        wait_until("replica1 running hold-b", || pool_at(&context, "replica[1]"), |p| p.active == 1).await?;
        ensure!(instances_that_ran(&context, "SELECT pg_sleep(60), 'hold-b'").await? == ["replica1"]);
        let (r0, r1) = (pool_at(&context, "replica[0]").await?, pool_at(&context, "replica[1]").await?);
        ensure!(r0.active == 1 && r1.active == 1, "balanced: {r0:?} {r1:?}");

        terminate_on(&context, 0, "SELECT pg_sleep(60)").await?;
        terminate_on(&context, 1, "SELECT pg_sleep(60)").await?;
        ensure!(a.await?.is_err() && b.await?.is_err(), "held queries were terminated");
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn fewest_active_queries_counts_every_users_queries_on_a_replica() -> Result<()> {
    const OTHER: &str = "other_user";
    let config = routing_config(&["replica0", "replica1"], &[])?;
    let userlist = hcl_value(&format!(
        r#"[{{ name = "ats1999", password = "badboy" }}, {{ name = "{OTHER}", password = "other_pw" }}]"#
    ))?;
    let config = with_settings(&config, &["databases", "pg_gateway_test"], &[("userlist", userlist)])?;
    runner::run_with_replicas("fewest_active_queries_counts_every_users_queries_on_a_replica", &config, 2, |context| async move {
        on_every_instance(&context, &format!("CREATE ROLE {OTHER} LOGIN PASSWORD 'other_pw'")).await?;

        // Another user's long query lands on replica0 (nothing running: first replica).
        let other = context.gateway.connection_string_for(OTHER, "other_pw", "pg_gateway_test");
        let held = hold(GatewayClient::connect_to(&other).await?, "SELECT pg_sleep(60), 'other-user'");
        wait_until("replica0 busy for other_user", || admin::pool_state_at(&context.gateway, Some(OTHER), "replica[0]"), |p| p.active == 1).await?;

        // ats1999 has no connections on either replica, but replica0 is running a query, so
        // the read goes to replica1.
        let client = GatewayClient::connect(&context).await?;
        ensure!(who_answers(&client, "ats1999-read").await? == "replica1");
        ensure!(instances_that_ran(&context, &format!("SELECT {WHO}, 'ats1999-read'")).await? == ["replica1"]);

        terminate_on(&context, 0, "SELECT pg_sleep(60)").await?;
        ensure!(held.await?.is_err());
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn read_routing_falls_back_to_the_primary_when_no_replica_is_reachable() -> Result<()> {
    // `replica-down` is configured but no such host exists on the test network.
    let config = routing_config(&["replica-down"], &[])?;
    runner::run_with_replicas("read_routing_falls_back_to_the_primary_when_no_replica_is_reachable", &config, 0, |context| async move {
        // The health check (from startup, every second) marks it down.
        let rows = wait_until("replica marked down", || admin::replicas(&context.gateway), |r| r.len() == 1 && !r[0].healthy).await?;
        ensure!(rows[0].last_error.is_some(), "{rows:?}");

        // Reads go to the primary without even trying the replica.
        let client = GatewayClient::connect(&context).await?;
        for tag in ["fallback-1", "fallback-2"] {
            ensure!(who_answers(&client, tag).await? == PRIMARY);
            ensure!(instances_that_ran(&context, &format!("SELECT {WHO}, '{tag}'")).await? == [PRIMARY]);
        }
        let replica = pool_at(&context, "replica[0]").await?;
        ensure!(replica.connections_opened == 0 && replica.login_failures == 0, "{replica:?}");
        client.close().await;
        Ok(())
    })
    .await
}
