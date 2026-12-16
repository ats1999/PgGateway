//! `admin_database`: the virtual admin console answers on the configured name only.

use anyhow::{ensure, Result};
use hcl::Value;

use super::setup::{
    admin,
    client::{connect_err, GatewayClient},
    config::{with_settings, SINGLE_PRIMARY},
    runner,
};

#[tokio::test]
async fn custom_admin_database_name_serves_the_console_and_the_default_name_does_not() -> Result<()>
{
    let config = with_settings(
        SINGLE_PRIMARY,
        &[],
        &[("admin_database", Value::from("gw_admin"))],
    )?;
    runner::run(
        "custom_admin_database_name_serves_the_console_and_the_default_name_does_not",
        &config,
        |context| async move {
            // Put a client on a pool so the console has something to report.
            let client = GatewayClient::connect(&context).await?;
            client.pid("seen-by-admin").await?;

            let custom = context
                .gateway
                .connection_string_for("ats1999", "badboy", "gw_admin");
            let pools = admin::rows_at(&custom, "SHOW POOLS").await?;
            ensure!(
                pools.len() == 1,
                "the console under its custom name lists the pool: {pools:?}"
            );
            let clients = admin::rows_at(&custom, "SHOW CLIENTS").await?;
            ensure!(
                clients
                    .iter()
                    .any(|row| row.iter().any(|c| c.as_deref() == Some("pg_gateway_test"))),
                "{clients:?}"
            );

            // `pg_gateway` is now just an unknown database.
            let default = context
                .gateway
                .connection_string_for("ats1999", "badboy", "pg_gateway");
            let message = connect_err(&default).await?;
            ensure!(
                message == "user \"ats1999\" is not allowed for database \"pg_gateway\"",
                "unexpected error: {message}"
            );

            // Ordinary databases are unaffected.
            ensure!(client.run("SELECT 1").await?[0][0].as_deref() == Some("1"));
            client.close().await;
            Ok(())
        },
    )
    .await
}
