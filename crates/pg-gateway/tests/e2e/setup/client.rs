//! A real `tokio-postgres` client talking to the gateway.

use anyhow::{bail, Context, Result};
use tokio::task::JoinHandle;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use super::{test_context::TestContext, wait::WAIT};

pub struct GatewayClient {
    client: Client,
    task: JoinHandle<Result<(), tokio_postgres::Error>>,
}

impl GatewayClient {
    /// Connect as the fixture user (`ats1999`) to `pg_gateway_test`.
    pub async fn connect(context: &TestContext) -> Result<Self> {
        Self::connect_to(&context.gateway.connection_string()).await
    }

    /// Connect with a full connection string (another user or database).
    pub async fn connect_to(connection_string: &str) -> Result<Self> {
        let (client, connection) = tokio_postgres::connect(connection_string, NoTls)
            .await
            .context("connect through the gateway")?;
        let task = tokio::spawn(connection);
        Ok(Self { client, task })
    }

    /// The underlying `tokio-postgres` client, for the extended protocol (`query`, `prepare`).
    pub fn inner(&self) -> &Client {
        &self.client
    }

    /// Run `sql` (simple protocol, so Postgres logs it verbatim as `statement: <sql>`).
    pub async fn run(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let mut rows = Vec::new();
        for message in self
            .client
            .simple_query(sql)
            .await
            .with_context(|| format!("run `{sql}`"))?
        {
            if let SimpleQueryMessage::Row(row) = message {
                rows.push(
                    (0..row.len())
                        .map(|i| row.get(i).map(str::to_string))
                        .collect(),
                );
            }
        }
        Ok(rows)
    }

    /// Run `sql`, which must fail; returns the server's error message.
    pub async fn run_err(&self, sql: &str) -> Result<String> {
        match self.client.simple_query(sql).await {
            Ok(_) => bail!("`{sql}` should have failed"),
            Err(error) => Ok(error_message(&error)),
        }
    }

    /// Backend pid of the server connection that ran this statement. `tag` makes the statement
    /// unique in the Postgres log: `SELECT pg_backend_pid(), '<tag>'`.
    pub async fn pid(&self, tag: &str) -> Result<i32> {
        let rows = self.run(&tagged(tag)).await?;
        rows.first()
            .and_then(|row| row.first().cloned().flatten())
            .context("no pid returned")?
            .parse()
            .context("pid")
    }

    pub async fn show(&self, setting: &str) -> Result<String> {
        self.run(&format!("SHOW {setting}"))
            .await?
            .first()
            .and_then(|row| row.first().cloned().flatten())
            .context("SHOW returned nothing")
    }

    /// Wait for the gateway to end this connection on its own; returns the error it sent (a
    /// FATAL arriving while the client is idle ends the connection task with that error).
    pub async fn disconnect_reason(self) -> Result<String> {
        let result = tokio::time::timeout(WAIT, self.task)
            .await
            .context("gateway never closed the connection")?
            .context("connection task panicked")?;
        match result {
            Ok(()) => bail!("connection closed without an error message"),
            Err(error) => Ok(error_message(&error)),
        }
    }

    /// Disconnect and wait for the client's connection task to end.
    pub async fn close(self) {
        drop(self.client);
        let _ = tokio::time::timeout(WAIT, self.task).await;
    }
}

/// Connecting must fail; returns the server's error message.
pub async fn connect_err(connection_string: &str) -> Result<String> {
    match tokio_postgres::connect(connection_string, NoTls).await {
        Ok(_) => bail!("connection should have been refused"),
        Err(error) => Ok(error_message(&error)),
    }
}

/// The server's message for a database error, else the client library's description.
pub fn error_message(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => db.message().to_string(),
        None => error.to_string(),
    }
}

pub fn tagged(tag: &str) -> String {
    format!("SELECT pg_backend_pid(), '{tag}'")
}

/// A direct connection to Postgres, bypassing the gateway (for setup and for checks such as
/// `pg_stat_activity`).
pub async fn direct(context: &TestContext) -> Result<GatewayClient> {
    GatewayClient::connect_to(&context.postgres.connection_string()).await
}
