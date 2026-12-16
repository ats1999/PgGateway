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
use futures_util::{SinkExt, TryStreamExt};

use super::setup::{
    admin,
    client::GatewayClient,
    config::{hcl_value, with_settings},
    replicas::{
        hold, instances_that_ran, on_every_instance, pool_at, routing_config, terminate_on,
        who_answers, PRIMARY, WHO,
    },
    runner,
    test_context::TestContext,
    wait::wait_until,
};

// ── routing decisions ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn read_routing_sends_reads_to_a_replica_and_writes_to_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "read_routing_sends_reads_to_a_replica_and_writes_to_the_primary",
        &config,
        1,
        |context| async move {
            on_every_instance(&context, "CREATE TABLE items (id int)").await?;
            let client = GatewayClient::connect(&context).await?;

            // A write: would fail on the read-only replica, so succeeding proves it hit the primary.
            client.run("INSERT INTO items VALUES (1)").await?;
            // A read: answered by the replica.
            ensure!(who_answers(&client, "read").await? == "replica0");
            // No replication in this setup, so the replica doesn't have the row. This is the
            // read-your-writes caveat of automatic routing, made visible.
            let count = client.run("SELECT count(*) FROM items").await?;
            ensure!(
                count[0][0].as_deref() == Some("0"),
                "read must come from the replica: {count:?}"
            );

            // Postgres: each statement ran on exactly one instance, the right one.
            ensure!(
                instances_that_ran(&context, "INSERT INTO items VALUES (1)").await? == [PRIMARY]
            );
            ensure!(
                instances_that_ran(&context, &format!("SELECT {WHO}, 'read'")).await?
                    == ["replica0"]
            );
            ensure!(
                instances_that_ran(&context, "SELECT count(*) FROM items").await? == ["replica0"]
            );

            // Gateway: a replica pool exists and served the reads.
            let replica = pool_at(&context, "replica[0]").await?;
            ensure!(
                replica.checkouts == 2 && replica.connections_opened == 1,
                "{replica:?}"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn read_routing_keeps_a_whole_transaction_on_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "read_routing_keeps_a_whole_transaction_on_the_primary",
        &config,
        1,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("BEGIN").await?;
            ensure!(
                who_answers(&client, "inside-transaction").await? == PRIMARY,
                "reads inside a transaction stay with it"
            );
            client.run("COMMIT").await?;
            // A transaction started with a read is still a transaction: BEGIN goes to the primary.
            client.run("BEGIN READ ONLY").await?;
            ensure!(who_answers(&client, "read-only-transaction").await? == PRIMARY);
            client.run("COMMIT").await?;

            ensure!(
                instances_that_ran(&context, &format!("SELECT {WHO}, 'inside-transaction'"))
                    .await?
                    == [PRIMARY]
            );
            ensure!(pool_at(&context, "replica[0]").await?.checkouts == 0);
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn read_routing_sends_selects_that_may_write_to_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "read_routing_sends_selects_that_may_write_to_the_primary",
        &config,
        1,
        |context| async move {
            on_every_instance(&context, "CREATE TABLE items (id int); CREATE SEQUENCE ids").await?;
            let client = GatewayClient::connect(&context).await?;

            // Each of these fails on a read-only standby, so success means the primary ran it.
            for sql in [
                "SELECT nextval('ids')",
                "SELECT * FROM items FOR UPDATE",
                "WITH added AS (INSERT INTO items VALUES (7) RETURNING id) SELECT id FROM added",
                "SELECT pg_advisory_lock(1), pg_advisory_unlock(1)",
            ] {
                client
                    .run(sql)
                    .await
                    .with_context(|| format!("`{sql}` must go to the primary"))?;
                ensure!(
                    instances_that_ran(&context, sql).await? == [PRIMARY],
                    "{sql}"
                );
            }
            // Several statements in one query also stay on the primary.
            let rows = client.run(&format!("SELECT 1; SELECT {WHO}")).await?;
            ensure!(
                rows.last().and_then(|r| r[0].as_deref()) == Some(PRIMARY),
                "{rows:?}"
            );
            ensure!(pool_at(&context, "replica[0]").await?.checkouts == 0);
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn primary_hint_in_a_comment_keeps_a_read_on_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "primary_hint_in_a_comment_keeps_a_read_on_the_primary",
        &config,
        1,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;

            // Simple protocol: block comment before or after, line comment, extra text around it.
            for (tag, sql) in [
                (
                    "leading",
                    format!("/* pg_gateway:primary */ SELECT {WHO}, 'leading'"),
                ),
                (
                    "trailing",
                    format!("SELECT {WHO}, 'trailing' /* pg_gateway:primary */"),
                ),
                (
                    "line",
                    format!("SELECT {WHO}, 'line' -- pg_gateway:primary"),
                ),
                (
                    "with-other-text",
                    format!("/* app=billing pg_gateway:primary */ SELECT {WHO}, 'with-other-text'"),
                ),
            ] {
                let rows = client.run(&sql).await?;
                ensure!(rows[0][0].as_deref() == Some(PRIMARY), "{tag}: {rows:?}");
                ensure!(
                    instances_that_ran(&context, &sql).await? == [PRIMARY],
                    "{tag}"
                );
            }

            // Extended protocol (prepared statement): the hint is part of the parsed SQL, and the
            // statement's executions stay where it was prepared.
            let pg = client.inner();
            let hinted = pg
                .prepare(&format!(
                    "/* pg_gateway:primary */ SELECT {WHO}, 'prepared-hint'"
                ))
                .await?;
            for _ in 0..2 {
                ensure!(pg.query_one(&hinted, &[]).await?.get::<_, String>(0) == PRIMARY);
            }

            // Not hints: the same text in a string literal, or in another case. These are plain
            // reads and go to the replica.
            let literal = client
                .run(&format!("SELECT {WHO}, 'pg_gateway:primary'"))
                .await?;
            ensure!(literal[0][0].as_deref() == Some("replica0"), "{literal:?}");
            let upper = client
                .run(&format!("/* PG_GATEWAY:PRIMARY */ SELECT {WHO}, 'upper'"))
                .await?;
            ensure!(upper[0][0].as_deref() == Some("replica0"), "{upper:?}");

            // Gateway: only the two non-hint reads used the replica pool.
            let replica = pool_at(&context, "replica[0]").await?;
            ensure!(replica.checkouts == 2, "{replica:?}");
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn read_routing_routes_extended_protocol_queries_and_prepared_statements() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas(
        "read_routing_routes_extended_protocol_queries_and_prepared_statements",
        &config,
        1,
        |context| async move {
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
            ensure!(
                pg.execute("INSERT INTO items VALUES ($1)", &[&5_i32])
                    .await?
                    == 1
            );
            ensure!(
                instances_that_ran(&context, "INSERT INTO items VALUES ($1)").await? == [PRIMARY]
            );
            ensure!(
                instances_that_ran(&context, &format!("SELECT {WHO}, 'prepared'")).await?
                    == ["replica0"]
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}

// ── every kind of statement ───────────────────────────────────────────────────────────

/// Run each statement through the gateway (simple protocol, so Postgres logs it verbatim) and
/// check it succeeded and ran on `expected` only.
async fn run_each_on(
    context: &TestContext,
    client: &GatewayClient,
    expected: &str,
    statements: &[&str],
) -> Result<()> {
    for sql in statements {
        client
            .run(sql)
            .await
            .with_context(|| format!("`{sql}` through the gateway"))?;
        let ran = instances_that_ran(context, sql).await?;
        ensure!(
            ran == [expected],
            "`{sql}` ran on {ran:?}, expected only {expected}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn read_routing_sends_every_kind_of_read_to_a_replica() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("read_routing_sends_every_kind_of_read_to_a_replica", &config, 1, |context| async move {
        on_every_instance(&context, "CREATE TABLE items (id int, grp int); CREATE TABLE other (id int)").await?;
        let client = GatewayClient::connect(&context).await?;

        let reads = [
            "SELECT DISTINCT grp FROM items ORDER BY grp",
            "SELECT DISTINCT ON (grp) grp, id FROM items ORDER BY grp, id DESC",
            "SELECT grp, count(*) FROM items GROUP BY ROLLUP (grp) HAVING count(*) >= 0",
            "SELECT id, rank() OVER (PARTITION BY grp ORDER BY id) FROM items",
            "SELECT count(*) FILTER (WHERE grp > 1) FROM items",
            "SELECT * FROM items JOIN other USING (id) LEFT JOIN other o2 ON o2.id = items.id",
            "SELECT * FROM items i, LATERAL (SELECT * FROM other o WHERE o.id = i.id LIMIT 1) s",
            "SELECT id FROM items WHERE id IN (SELECT id FROM other) OR EXISTS (SELECT 1 FROM other)",
            "SELECT (SELECT max(id) FROM other) AS scalar_subquery",
            "SELECT id FROM items UNION SELECT id FROM other EXCEPT SELECT 0",
            "WITH RECURSIVE r(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT count(*) FROM r",
            "WITH x AS (SELECT id FROM items) SELECT count(*) FROM x",
            "VALUES (1, 'values-read'), (2, 'b')",
            "TABLE items",
            "SELECT * FROM generate_series(1, 3) AS g(n)",
            "SELECT relname FROM pg_catalog.pg_class WHERE relname = 'items'",
            "SELECT pg_is_in_recovery(), version(), current_user",
            "SELECT \"id\" FROM \"items\" WHERE 'insert into x; delete' <> '' -- update in a comment",
            "SELECT $$ for update $$, E'it\\'s', '{\"a\": 1}'::jsonb -> 'a'",
        ];
        run_each_on(&context, &client, "replica0", &reads).await?;

        // Extended protocol: a parameterised read is prepared and executed on the replica.
        let read = "SELECT count(*) FROM items JOIN other USING (id) WHERE items.grp = $1";
        let pg = client.inner();
        ensure!(pg.query_one(read, &[&1_i32]).await?.get::<_, i64>(0) == 0);
        ensure!(instances_that_ran(&context, read).await? == ["replica0"]);

        // Gateway: the primary was used only for the client's login (the gateway logs a client
        // in on a primary connection); every query, prepare, execute and close went to the
        // replica.
        let primary = pool_at(&context, "primary").await?;
        ensure!(primary.checkouts == 1, "only the login may use the primary: {primary:?}");
        ensure!(pool_at(&context, "replica[0]").await?.checkouts as usize >= reads.len());
        client.close().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn read_routing_sends_every_kind_of_write_and_command_to_the_primary() -> Result<()> {
    let config = routing_config(&["replica0"], &[])?;
    runner::run_with_replicas("read_routing_sends_every_kind_of_write_and_command_to_the_primary", &config, 1, |context| async move {
        on_every_instance(
            &context,
            "CREATE TABLE items (id int PRIMARY KEY, grp int); CREATE SEQUENCE ids; \
             CREATE PROCEDURE add_item(i int) LANGUAGE sql AS $$ INSERT INTO items VALUES (i, 0) $$",
        )
        .await?;
        let client = GatewayClient::connect(&context).await?;

        // Writes fail on the read-only replica, so each succeeding is a second proof.
        let writes = [
            // DML.
            "INSERT INTO items VALUES (1, 1)",
            "INSERT INTO items VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET grp = excluded.grp RETURNING id",
            "UPDATE items SET grp = 3 WHERE id = 1",
            "DELETE FROM items WHERE id = 99",
            // Writes hidden in read-shaped statements.
            "WITH x AS (SELECT 2 AS id) INSERT INTO items SELECT id, 0 FROM x",
            "WITH moved AS (DELETE FROM items WHERE id = 2 RETURNING id) SELECT count(*) FROM moved",
            "SELECT id INTO items_copy FROM items",
            "SELECT * FROM items FOR SHARE",
            "SELECT * FROM items FOR NO KEY UPDATE SKIP LOCKED",
            // Functions that write or take locks, in every spelling.
            "SELECT nextval('ids')",
            "SELECT \"nextval\"('ids')",
            "SELECT pg_catalog.nextval('ids')",
            "VALUES (nextval('ids'))",
            "SELECT setval('ids', 10)",
            "SELECT pg_advisory_xact_lock(7)",
            "SELECT txid_current()",
            "SELECT pg_notify('routing', 'select')",
            // Procedures and anonymous blocks.
            "CALL add_item(3)",
            "DO $$ BEGIN INSERT INTO items VALUES (4, 0); END $$",
            // DDL.
            "CREATE TABLE items_as AS SELECT * FROM items",
            "TRUNCATE items_as",
            "CREATE INDEX items_grp ON items (grp)",
            "CREATE VIEW items_view AS SELECT * FROM items",
            "CREATE MATERIALIZED VIEW items_mv AS SELECT * FROM items",
            "REFRESH MATERIALIZED VIEW items_mv",
            "ALTER TABLE items ADD COLUMN note text",
            "COMMENT ON TABLE items IS 'select only'",
            "GRANT SELECT ON items TO PUBLIC",
            "REVOKE SELECT ON items FROM PUBLIC",
            "DROP VIEW items_view",
            // Maintenance.
            "VACUUM items",
            "ANALYZE items",
            "REINDEX TABLE items",
            "CLUSTER items USING items_pkey",
        ];
        run_each_on(&context, &client, PRIMARY, &writes).await?;

        // Commands that change no data but aren't plain queries: the primary too.
        let commands = [
            "SET search_path = public",
            "SHOW search_path",
            "RESET search_path",
            "EXPLAIN SELECT * FROM items",
            "LISTEN routing",
            "NOTIFY routing, 'x'",
            "UNLISTEN routing",
            // SQL-level prepared statements and cursors: every step on the primary, so they
            // meet again on its connection.
            "PREPARE by_id (int) AS SELECT * FROM items WHERE id = $1",
            "EXECUTE by_id (1)",
            "DEALLOCATE by_id",
            "DECLARE held CURSOR WITH HOLD FOR SELECT id FROM items",
            "FETCH 1 FROM held",
            "CLOSE held",
            // Read-only, but outside what the classifier proves safe.
            "(SELECT id FROM items)",
            "SELECT currval('ids')",
            // Transactions and savepoints, started with a read-only transaction.
            "START TRANSACTION READ ONLY",
            "SAVEPOINT s1",
            "SELECT count(*) FROM items",
            "ROLLBACK TO SAVEPOINT s1",
            "RELEASE SAVEPOINT s1",
            "COMMIT",
        ];
        run_each_on(&context, &client, PRIMARY, &commands).await?;

        // COPY in both directions (tokio-postgres sends COPY with the extended protocol).
        let pg = client.inner();
        let copy_in = "COPY items (id, grp) FROM STDIN";
        let sink = pg.copy_in(copy_in).await?;
        futures_util::pin_mut!(sink);
        sink.send(bytes::Bytes::from_static(b"10\t1\n11\t1\n")).await?;
        ensure!(sink.finish().await? == 2);
        let copy_out = "COPY items (id) TO STDOUT";
        let out: Vec<bytes::Bytes> = pg.copy_out(copy_out).await?.try_collect().await?;
        ensure!(out.concat().split(|b| *b == b'\n').any(|line| line == b"11"), "copied rows include 11");
        // Extended-protocol writes.
        let update = "UPDATE items SET grp = $1 WHERE id = $2";
        ensure!(pg.execute(update, &[&5_i32, &10_i32]).await? == 1);
        let next = "SELECT nextval($1::text::regclass)";
        pg.query_one(next, &[&"ids"]).await?;
        for sql in [copy_in, copy_out, update, next] {
            ensure!(instances_that_ran(&context, sql).await? == [PRIMARY], "{sql}");
        }

        // Gateway: the replica pool was never used.
        let replica = pool_at(&context, "replica[0]").await?;
        ensure!(replica.checkouts == 0 && replica.connections_opened == 0, "{replica:?}");
        client.close().await;
        Ok(())
    })
    .await
}

// ── replica selection: fewest active queries ──────────────────────────────────────────

#[tokio::test]
async fn reads_go_to_the_replica_with_the_fewest_active_queries() -> Result<()> {
    let config = routing_config(&["replica0", "replica1"], &[])?;
    runner::run_with_replicas(
        "reads_go_to_the_replica_with_the_fewest_active_queries",
        &config,
        2,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let who_and_pid = |tag: &'static str| {
                let client = &client;
                async move {
                    let rows = client
                        .run(&format!("SELECT {WHO}, pg_backend_pid(), '{tag}'"))
                        .await?;
                    Ok::<_, anyhow::Error>((
                        rows[0][0].clone().context("who")?,
                        rows[0][1].clone().context("pid")?,
                    ))
                }
            };

            // Nothing running anywhere: a tie, so the replica with an idle connection, and before
            // any exists, the first replica. Sequential reads keep reusing that one connection.
            let first = who_and_pid("idle-1").await?;
            ensure!(first.0 == "replica0", "{first:?}");
            ensure!(who_and_pid("idle-2").await? == first);
            ensure!(who_and_pid("idle-3").await? == first);

            // A long query occupies replica0: the next reads go to replica1 (0 active < 1).
            let a = hold(
                GatewayClient::connect(&context).await?,
                "SELECT pg_sleep(60), 'hold-a'",
            );
            wait_until(
                "replica0 running hold-a",
                || pool_at(&context, "replica[0]"),
                |p| p.active == 1,
            )
            .await?;
            ensure!(
                instances_that_ran(&context, "SELECT pg_sleep(60), 'hold-a'").await?
                    == ["replica0"]
            );
            ensure!(who_and_pid("while-a").await?.0 == "replica1");

            // A second long query also goes to replica1, the less busy one: load is now 1 and 1.
            let b = hold(
                GatewayClient::connect(&context).await?,
                "SELECT pg_sleep(60), 'hold-b'",
            );
            wait_until(
                "replica1 running hold-b",
                || pool_at(&context, "replica[1]"),
                |p| p.active == 1,
            )
            .await?;
            ensure!(
                instances_that_ran(&context, "SELECT pg_sleep(60), 'hold-b'").await?
                    == ["replica1"]
            );
            let (r0, r1) = (
                pool_at(&context, "replica[0]").await?,
                pool_at(&context, "replica[1]").await?,
            );
            ensure!(r0.active == 1 && r1.active == 1, "balanced: {r0:?} {r1:?}");

            terminate_on(&context, 0, "SELECT pg_sleep(60)").await?;
            terminate_on(&context, 1, "SELECT pg_sleep(60)").await?;
            ensure!(
                a.await?.is_err() && b.await?.is_err(),
                "held queries were terminated"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn fewest_active_queries_counts_every_users_queries_on_a_replica() -> Result<()> {
    const OTHER: &str = "other_user";
    let config = routing_config(&["replica0", "replica1"], &[])?;
    let userlist = hcl_value(&format!(
        r#"[{{ name = "ats1999", password = "badboy" }}, {{ name = "{OTHER}", password = "other_pw" }}]"#
    ))?;
    let config = with_settings(
        &config,
        &["databases", "pg_gateway_test"],
        &[("userlist", userlist)],
    )?;
    runner::run_with_replicas(
        "fewest_active_queries_counts_every_users_queries_on_a_replica",
        &config,
        2,
        |context| async move {
            on_every_instance(
                &context,
                &format!("CREATE ROLE {OTHER} LOGIN PASSWORD 'other_pw'"),
            )
            .await?;

            // Another user's long query lands on replica0 (nothing running: first replica).
            let other = context
                .gateway
                .connection_string_for(OTHER, "other_pw", "pg_gateway_test");
            let held = hold(
                GatewayClient::connect_to(&other).await?,
                "SELECT pg_sleep(60), 'other-user'",
            );
            wait_until(
                "replica0 busy for other_user",
                || admin::pool_state_at(&context.gateway, Some(OTHER), "replica[0]"),
                |p| p.active == 1,
            )
            .await?;

            // ats1999 has no connections on either replica, but replica0 is running a query, so
            // the read goes to replica1.
            let client = GatewayClient::connect(&context).await?;
            ensure!(who_answers(&client, "ats1999-read").await? == "replica1");
            ensure!(
                instances_that_ran(&context, &format!("SELECT {WHO}, 'ats1999-read'")).await?
                    == ["replica1"]
            );

            terminate_on(&context, 0, "SELECT pg_sleep(60)").await?;
            ensure!(held.await?.is_err());
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn read_routing_falls_back_to_the_primary_when_no_replica_is_reachable() -> Result<()> {
    // `replica-down` is configured but no such host exists on the test network.
    let config = routing_config(&["replica-down"], &[])?;
    runner::run_with_replicas(
        "read_routing_falls_back_to_the_primary_when_no_replica_is_reachable",
        &config,
        0,
        |context| async move {
            // The health check (from startup, every second) marks it down.
            let rows = wait_until(
                "replica marked down",
                || admin::replicas(&context.gateway),
                |r| r.len() == 1 && !r[0].healthy,
            )
            .await?;
            ensure!(rows[0].last_error.is_some(), "{rows:?}");

            // Reads go to the primary without even trying the replica.
            let client = GatewayClient::connect(&context).await?;
            for tag in ["fallback-1", "fallback-2"] {
                ensure!(who_answers(&client, tag).await? == PRIMARY);
                ensure!(
                    instances_that_ran(&context, &format!("SELECT {WHO}, '{tag}'")).await?
                        == [PRIMARY]
                );
            }
            let replica = pool_at(&context, "replica[0]").await?;
            ensure!(
                replica.connections_opened == 0 && replica.login_failures == 0,
                "{replica:?}"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}
