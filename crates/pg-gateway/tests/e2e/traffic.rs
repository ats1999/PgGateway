//! Rate limiting (per user × database) and traffic classes against a real Postgres.
//!
//! Rates use fractions (`0.5` = one unit every 2s) with `query_wait_timeout_seconds = 1`, so
//! "the second unit can't wait long enough" is deterministic: it needs 2s, may wait 1s, and is
//! refused immediately. Pacing is checked with a generous lower bound only. Checked from the
//! client (results, `ERROR 53400`), the gateway (`SHOW TRAFFIC`) and Postgres (a rejected
//! statement never reaches it).

use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{tagged, GatewayClient},
    config::{hcl_value, with_pool_config, with_settings, SINGLE_PRIMARY},
    runner,
    test_context::TestContext,
    wait::{wait_for_logged, wait_until},
};

const USER: &str = "ats1999";
const DB: &str = "pg_gateway_test";

/// Transaction mode plus `overrides` on the database's `pool_config`.
fn config(overrides: &[(&str, Value)]) -> Result<String> {
    let mut settings = vec![("pool_mode", Value::from("transaction"))];
    settings.extend(overrides.iter().cloned());
    with_pool_config(SINGLE_PRIMARY, &settings)
}

/// [`config`] plus top-level `traffic_classes` (an HCL list literal).
fn with_classes(classes: &str, overrides: &[(&str, Value)]) -> Result<String> {
    with_settings(
        &config(overrides)?,
        &[],
        &[("traffic_classes", hcl_value(classes)?)],
    )
}

fn one_query_per_two_seconds() -> Vec<(&'static str, Value)> {
    vec![
        ("query_rate_limit", Value::from(0.5)),
        ("query_rate_burst", Value::from(1)),
        ("query_wait_timeout_seconds", Value::from(1)),
    ]
}

fn user_limit_message() -> String {
    format!("rate limit exceeded for user \"{USER}\" on database \"{DB}\" (0.5 queries/s)")
}

/// Statement `sql` was never logged by Postgres (checked after `marker` was).
async fn never_ran(context: &TestContext, sql: &str, marker: &str) -> Result<()> {
    let log = wait_for_logged(context, marker).await?;
    ensure!(
        !log.iter().any(|s| s.sql == sql),
        "`{sql}` must not reach Postgres"
    );
    Ok(())
}

/// Poll until `sql` succeeds (the bucket refilled); proves the connection survived a rejection.
async fn eventually_runs(client: &GatewayClient, sql: &str) -> Result<()> {
    wait_until(
        "query admitted again",
        || async { Ok(client.run(sql).await.is_ok()) },
        |ok| *ok,
    )
    .await?;
    Ok(())
}

// ── phase 1: per user × database ───────────────────────────────────────────────────────

#[tokio::test]
async fn user_rate_limit_lets_a_burst_through_then_paces_the_rest() -> Result<()> {
    let config = config(&[
        ("query_rate_limit", Value::from(2)),
        ("query_rate_burst", Value::from(2)),
        ("query_wait_timeout_seconds", Value::from(10)),
    ])?;
    runner::run(
        "user_rate_limit_lets_a_burst_through_then_paces_the_rest",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let started = Instant::now();
            for i in 0..6 {
                client.pid(&format!("paced-{i}")).await?;
            }
            // 2 at once, then 4 more at 2/s: at least ~2s (lower bound only).
            let elapsed = started.elapsed();
            ensure!(
                elapsed >= Duration::from_millis(1500),
                "not paced: {elapsed:?}"
            );

            let row = admin::traffic_row(&context.gateway, "user", USER).await?;
            ensure!(
                row.admitted == 6 && row.rejected == 0 && row.waited >= 3,
                "{row:?}"
            );
            wait_for_logged(&context, &tagged("paced-5")).await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn user_rate_limit_rejects_work_that_cannot_wait_long_enough() -> Result<()> {
    runner::run(
        "user_rate_limit_rejects_work_that_cannot_wait_long_enough",
        &config(&one_query_per_two_seconds())?,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.pid("first").await?;

            // The next token is 2s away, the wait limit is 1s: refused at once, not after 1s.
            let started = Instant::now();
            let message = client.run_err(&tagged("refused")).await?;
            ensure!(message == user_limit_message(), "{message}");
            ensure!(
                started.elapsed() < Duration::from_millis(900),
                "refused without waiting: {:?}",
                started.elapsed()
            );

            // Non-fatal: still connected, and works once the bucket refills.
            ensure!(admin::client_states(&context.gateway).await?.len() == 1);
            eventually_runs(&client, &tagged("later")).await?;
            never_ran(&context, &tagged("refused"), &tagged("later")).await?;
            let row = admin::traffic_row(&context.gateway, "user", USER).await?;
            ensure!(row.rejected >= 1, "{row:?}");
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn transaction_in_progress_is_never_rate_limited() -> Result<()> {
    runner::run(
        "transaction_in_progress_is_never_rate_limited",
        &config(&one_query_per_two_seconds())?,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            // BEGIN starts new work (uses the only token); everything until COMMIT runs freely.
            client.run("BEGIN").await?;
            for i in 0..5 {
                client.pid(&format!("in-tx-{i}")).await?;
            }
            client.run("COMMIT").await?;
            // The next new work is limited again.
            ensure!(client.run_err("SELECT 1").await? == user_limit_message());
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn user_level_override_lifts_the_limit_for_one_user() -> Result<()> {
    let config = config(&one_query_per_two_seconds())?;
    let userlist = hcl_value(
        r#"[{ name = "ats1999", password = "badboy" },
            { name = "bulk_user", password = "bulk_pw", pool_config = { query_rate_limit = 0 } }]"#,
    )?;
    let config = with_settings(&config, &["databases", DB], &[("userlist", userlist)])?;
    runner::run(
        "user_level_override_lifts_the_limit_for_one_user",
        &config,
        |context| async move {
            let direct = GatewayClient::connect_to(&context.postgres.connection_string()).await?;
            direct
                .run("CREATE ROLE bulk_user LOGIN PASSWORD 'bulk_pw'")
                .await?;
            direct.close().await;

            let bulk = GatewayClient::connect_to(&context.gateway.connection_string_for(
                "bulk_user",
                "bulk_pw",
                DB,
            ))
            .await?;
            for i in 0..5 {
                bulk.pid(&format!("bulk-{i}")).await?;
            }
            let limited = GatewayClient::connect(&context).await?;
            limited.run("SELECT 1").await?;
            ensure!(limited.run_err("SELECT 2").await? == user_limit_message());
            // Only the limited user has a limiter.
            let users: Vec<String> = admin::traffic(&context.gateway)
                .await?
                .into_iter()
                .map(|r| r.name)
                .collect();
            ensure!(users == [USER], "{users:?}");
            bulk.close().await;
            limited.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn rejected_extended_protocol_batch_leaves_the_connection_usable() -> Result<()> {
    runner::run(
        "rejected_extended_protocol_batch_leaves_the_connection_usable",
        &config(&one_query_per_two_seconds())?,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("SELECT 1").await?;
            // One batch (Parse/Bind/Describe/Execute/Sync, unnamed statement) is one unit. It's
            // refused as a whole and the protocol stays in step.
            let error = client
                .inner()
                .query_typed("SELECT 'extended'", &[])
                .await
                .expect_err("refused");
            let message = error
                .as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_default();
            ensure!(message == user_limit_message(), "{error}");
            // Later the same kind of batch works on the same connection.
            wait_until(
                "extended query admitted",
                || async {
                    Ok(client
                        .inner()
                        .query_typed("SELECT 'extended-later'", &[])
                        .await
                        .is_ok())
                },
                |ok| *ok,
            )
            .await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn session_mode_is_rate_limited_too() -> Result<()> {
    let mut settings = one_query_per_two_seconds();
    settings.push(("pool_mode", Value::from("session")));
    runner::run(
        "session_mode_is_rate_limited_too",
        &with_pool_config(SINGLE_PRIMARY, &settings)?,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.pid("session-first").await?;
            ensure!(client.run_err(&tagged("session-refused")).await? == user_limit_message());
            eventually_runs(&client, &tagged("session-later")).await?;
            never_ran(
                &context,
                &tagged("session-refused"),
                &tagged("session-later"),
            )
            .await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}

// ── phase 2: traffic classes ───────────────────────────────────────────────────────────

#[tokio::test]
async fn comment_tag_puts_a_statement_in_a_class() -> Result<()> {
    let config = with_classes(
        // Its filter matches nobody here: only the comment tag puts statements in it.
        r#"[{ name = "reporting", users = ["reporting_user"], query_rate_limit = 0.5, query_rate_burst = 1 }]"#,
        &[("query_wait_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "comment_tag_puts_a_statement_in_a_class",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client
                .run("/* pg_gateway:class=reporting */ SELECT 1")
                .await?;
            let message = client
                .run_err("/* pg_gateway:class=reporting */ SELECT 2")
                .await?;
            ensure!(
                message == "rate limit exceeded for traffic class \"reporting\" (0.5 queries/s)",
                "{message}"
            );
            // Untagged work isn't in the class: unlimited.
            for i in 0..5 {
                client.pid(&format!("untagged-{i}")).await?;
            }
            let row = admin::traffic_row(&context.gateway, "class", "reporting").await?;
            ensure!(row.admitted == 1 && row.rejected == 1, "{row:?}");
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn max_active_queries_rejects_a_client_that_cannot_get_a_slot_in_time() -> Result<()> {
    let config = with_classes(
        r#"[{ name = "one-at-a-time", users = ["ats1999"], max_active_queries = 1 }]"#,
        &[
            ("query_wait_timeout_seconds", Value::from(1)),
            ("pool_size", Value::from(2)),
        ],
    )?;
    runner::run(
        "max_active_queries_rejects_a_client_that_cannot_get_a_slot_in_time",
        &config,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            // a's transaction holds the class's only slot until it ends.
            a.run("BEGIN").await?;
            ensure!(
                admin::traffic_row(&context.gateway, "class", "one-at-a-time")
                    .await?
                    .active
                    == 1
            );
            let started = Instant::now();
            let message = b.run_err(&tagged("b-refused")).await?;
            ensure!(
                message == "too many active queries for traffic class \"one-at-a-time\" (max 1)",
                "{message}"
            );
            ensure!(
                started.elapsed() >= Duration::from_millis(900),
                "waited for a slot first: {:?}",
                started.elapsed()
            );

            a.run("COMMIT").await?;
            let row = wait_until(
                "slot free",
                || admin::traffic_row(&context.gateway, "class", "one-at-a-time"),
                |r| r.active == 0,
            )
            .await?;
            ensure!(row.rejected == 1, "{row:?}");
            b.pid("b-after").await?;
            never_ran(&context, &tagged("b-refused"), &tagged("b-after")).await?;
            a.close().await;
            b.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn max_active_queries_admits_a_waiting_client_when_a_slot_frees() -> Result<()> {
    let config = with_classes(
        r#"[{ name = "one-at-a-time", max_active_queries = 1 }]"#,
        &[
            ("query_wait_timeout_seconds", Value::from(10)),
            ("pool_size", Value::from(2)),
        ],
    )?;
    runner::run(
        "max_active_queries_admits_a_waiting_client_when_a_slot_frees",
        &config,
        |context| async move {
            let a = GatewayClient::connect(&context).await?;
            let b = GatewayClient::connect(&context).await?;
            a.run("BEGIN").await?;
            let waiting = tokio::spawn(async move {
                let result = b.pid("b-waited").await;
                b.close().await;
                result
            });
            // b is waiting for the slot (the gateway shows it as `waiting`).
            wait_until(
                "b waiting",
                || admin::client_states(&context.gateway),
                |s| s.contains(&"waiting".to_string()),
            )
            .await?;
            a.run("COMMIT").await?;
            waiting.await?.context("b admitted after a's transaction")?;
            let row = admin::traffic_row(&context.gateway, "class", "one-at-a-time").await?;
            ensure!(row.waited >= 1 && row.rejected == 0, "{row:?}");
            a.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn application_name_selects_a_class_from_startup_or_set() -> Result<()> {
    let config = with_classes(
        r#"[{ name = "dashboards", application_names = ["metabase"], query_rate_limit = 0.5, query_rate_burst = 1 }]"#,
        &[("query_wait_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "application_name_selects_a_class_from_startup_or_set",
        &config,
        |context| async move {
            let message = "rate limit exceeded for traffic class \"dashboards\" (0.5 queries/s)";
            // application_name from the connection string (startup packet).
            let metabase = GatewayClient::connect_to(&format!(
                "{} application_name=metabase",
                context.gateway.connection_string()
            ))
            .await?;
            metabase.run("SELECT 1").await?;
            ensure!(metabase.run_err("SELECT 2").await? == message);

            // Other applications aren't in the class.
            let other = GatewayClient::connect(&context).await?;
            for _ in 0..3 {
                other.run("SELECT 1").await?;
            }
            // A tracked SET moves a client into the class (the bucket is still empty).
            other.run("SET application_name = 'metabase'").await?;
            ensure!(other.run_err("SELECT 3").await? == message);
            metabase.close().await;
            other.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn statement_filter_limits_writes_but_not_reads() -> Result<()> {
    let config = with_classes(
        r#"[{ name = "writes", statements = "write", query_rate_limit = 0.5, query_rate_burst = 1 }]"#,
        &[("query_wait_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "statement_filter_limits_writes_but_not_reads",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            client.run("CREATE TABLE traffic_items (id int)").await?;
            let message = client
                .run_err("INSERT INTO traffic_items VALUES (1)")
                .await?;
            ensure!(
                message == "rate limit exceeded for traffic class \"writes\" (0.5 queries/s)",
                "{message}"
            );
            for _ in 0..5 {
                client.run("SELECT count(*) FROM traffic_items").await?;
            }
            never_ran(
                &context,
                "INSERT INTO traffic_items VALUES (1)",
                "SELECT count(*) FROM traffic_items",
            )
            .await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn shadow_mode_counts_but_never_limits() -> Result<()> {
    let config = with_classes(
        r#"[{ name = "watch", query_rate_limit = 0.5, query_rate_burst = 1, mode = "shadow" }]"#,
        &[("query_wait_timeout_seconds", Value::from(1))],
    )?;
    runner::run(
        "shadow_mode_counts_but_never_limits",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            let started = Instant::now();
            for i in 0..5 {
                client.pid(&format!("shadow-{i}")).await?;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(2),
                "never delayed: {:?}",
                started.elapsed()
            );
            let row = admin::traffic_row(&context.gateway, "class", "watch").await?;
            ensure!(
                row.admitted == 5 && row.rejected == 0 && row.waited == 0,
                "{row:?}"
            );
            ensure!(
                row.shadowed == 4,
                "would have limited all but the first: {row:?}"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn first_matching_class_wins_and_show_traffic_lists_every_limiter() -> Result<()> {
    let config = with_classes(
        r#"[{ name = "first", users = ["ats1999"], max_active_queries = 5 },
            { name = "second", max_active_queries = 5 }]"#,
        &[("query_rate_limit", Value::from(100))],
    )?;
    runner::run(
        "first_matching_class_wins_and_show_traffic_lists_every_limiter",
        &config,
        |context| async move {
            let client = GatewayClient::connect(&context).await?;
            for _ in 0..3 {
                client.run("SELECT 1").await?;
            }
            let rows = admin::traffic(&context.gateway).await?;
            let summary: Vec<(String, String, i64)> = rows
                .iter()
                .map(|r| (r.scope.clone(), r.name.clone(), r.admitted))
                .collect();
            ensure!(
                summary
                    == [
                        ("class".to_string(), "first".to_string(), 3),
                        ("class".to_string(), "second".to_string(), 0),
                        ("user".to_string(), USER.to_string(), 3),
                    ],
                "{summary:?}"
            );
            client.close().await;
            Ok(())
        },
    )
    .await
}
