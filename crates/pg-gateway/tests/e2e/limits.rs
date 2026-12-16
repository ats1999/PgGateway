//! Client and pool caps at runtime: `max_db_client_connections`, and a user-level `pool_size`
//! override taking effect per pool.

use anyhow::{ensure, Context, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{connect_err, direct, GatewayClient},
    config::{hcl_value, with_pool_config, with_settings, SINGLE_PRIMARY},
    runner,
    wait::{wait_for_user_pool, wait_until},
};

// ── max_db_client_connections ──────────────────────────────────────────────────────────

#[tokio::test]
async fn max_db_client_connections_refuses_the_client_past_the_cap_until_one_leaves() -> Result<()>
{
    let config = with_pool_config(
        SINGLE_PRIMARY,
        &[
            ("pool_mode", Value::from("transaction")),
            ("max_db_client_connections", Value::from(2)),
        ],
    )?;
    runner::run(
        "max_db_client_connections_refuses_the_client_past_the_cap_until_one_leaves",
        &config,
        |context| async move {
            // Exactly at the cap: both clients get in.
            let first = GatewayClient::connect(&context).await?;
            first.pid("first").await?;
            let second = GatewayClient::connect(&context).await?;
            second.pid("second").await?;

            // One past the cap: refused with the reason.
            let message = connect_err(&context.gateway.connection_string()).await?;
            ensure!(
                message == "max_db_client_connections (2) reached for database \"pg_gateway_test\"",
                "unexpected error: {message}"
            );

            // The admin console is a different database and isn't counted against the cap
            // (each admin query below opens a fresh admin connection while the cap is reached).
            ensure!(admin::client_states(&context.gateway).await?.len() == 2);

            // A slot frees when a client disconnects.
            first.close().await;
            wait_until(
                "one client left",
                || admin::client_states(&context.gateway),
                |s| s.len() == 1,
            )
            .await?;
            let third = GatewayClient::connect(&context).await?;
            third.pid("third").await?;
            ensure!(admin::client_states(&context.gateway).await?.len() == 2);

            second.close().await;
            third.close().await;
            Ok(())
        },
    )
    .await
}

// ── user-level pool_config ─────────────────────────────────────────────────────────────

const OTHER_USER: &str = "other_user";
const OTHER_PASSWORD: &str = "other_pw";

/// Number of backends Postgres has for `user`, not counting the connection asking.
async fn backends_of(context: &super::setup::test_context::TestContext, user: &str) -> Result<i64> {
    let pg = direct(context).await?;
    let rows = pg
        .run(&format!(
            "SELECT count(*) FROM pg_stat_activity WHERE usename = '{user}' AND backend_type = 'client backend' \
             AND pid <> pg_backend_pid()"
        ))
        .await?;
    let count = rows[0][0].as_deref().context("count")?.parse()?;
    pg.close().await;
    Ok(count)
}

#[tokio::test]
async fn user_pool_size_override_caps_each_users_pool_at_its_own_size() -> Result<()> {
    // Database pool_size = 2 (fixture). ats1999 lowers it to 1, other_user raises it to 3.
    let userlist = hcl_value(&format!(
        r#"[
          {{ name = "ats1999", password = "badboy", pool_config = {{ pool_size = 1 }} }},
          {{ name = "{OTHER_USER}", password = "{OTHER_PASSWORD}", pool_config = {{ pool_size = 3 }} }},
        ]"#
    ))?;
    let config = with_settings(
        SINGLE_PRIMARY,
        &["databases", "pg_gateway_test"],
        &[("userlist", userlist)],
    )?;
    let config = with_pool_config(
        &config,
        &[
            ("pool_mode", Value::from("session")),
            ("query_wait_timeout_seconds", Value::from(1)),
        ],
    )?;
    runner::run(
        "user_pool_size_override_caps_each_users_pool_at_its_own_size",
        &config,
        |context| async move {
            let pg = direct(&context).await?;
            pg.run(&format!(
                "CREATE ROLE {OTHER_USER} LOGIN PASSWORD '{OTHER_PASSWORD}'"
            ))
            .await?;
            pg.close().await;
            let other = context.gateway.connection_string_for(
                OTHER_USER,
                OTHER_PASSWORD,
                "pg_gateway_test",
            );

            // ats1999: one connection, the second client waits and times out.
            let a1 = GatewayClient::connect(&context).await?;
            a1.pid("a1").await?;
            let message = connect_err(&context.gateway.connection_string()).await?;
            ensure!(
                message.starts_with("query_wait_timeout"),
                "unexpected error: {message}"
            );
            let state =
                wait_for_user_pool(&context, "ats1999", "ats1999 at its cap", |p| p.active == 1)
                    .await?;
            ensure!(
                state.wait_timeouts == 1 && state.connections_opened == 1,
                "{state:?}"
            );

            // other_user: three connections (above the database's 2), the fourth times out.
            let mut others = Vec::new();
            for i in 0..3 {
                let client = GatewayClient::connect_to(&other).await?;
                client.pid(&format!("o{i}")).await?;
                others.push(client);
            }
            let message = connect_err(&other).await?;
            ensure!(
                message.starts_with("query_wait_timeout"),
                "unexpected error: {message}"
            );
            let state = wait_for_user_pool(&context, OTHER_USER, "other_user at its cap", |p| {
                p.active == 3
            })
            .await?;
            ensure!(
                state.wait_timeouts == 1 && state.connections_opened == 3,
                "{state:?}"
            );

            // Postgres agrees on how many backends each user has (earlier direct connections may
            // take a moment to leave pg_stat_activity, hence the wait).
            wait_until(
                "3 other_user backends",
                || backends_of(&context, OTHER_USER),
                |n| *n == 3,
            )
            .await?;
            wait_until(
                "1 ats1999 backend",
                || backends_of(&context, "ats1999"),
                |n| *n == 1,
            )
            .await?;

            a1.close().await;
            for client in others {
                client.close().await;
            }
            Ok(())
        },
    )
    .await
}
