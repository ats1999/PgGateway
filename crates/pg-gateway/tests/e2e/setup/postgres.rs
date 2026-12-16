use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{runners::AsyncRunner, ContainerAsync, ImageExt},
};

use super::pg_log::{self, LoggedStatement};

/// Docker DNS name for Postgres on the shared test network (reachable from the gateway container).
pub const POSTGRES_UPSTREAM_HOST: &str = "postgres";

/// Postgres image tag for every instance: `PG_E2E_POSTGRES_TAG` (CI runs a version matrix),
/// default `11-alpine`.
pub fn postgres_tag() -> String {
    std::env::var("PG_E2E_POSTGRES_TAG").unwrap_or_else(|_| "11-alpine".to_string())
}

/// Docker DNS name of replica `index` (see [`TestPostgres::start_replica`]).
pub fn replica_host(index: usize) -> String {
    format!("replica{index}")
}

pub struct TestPostgres {
    _container: ContainerAsync<Postgres>,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub database: String,
    pub network: String,
    pub container_name: String,
    /// Hostname the gateway container should use for the upstream Postgres (same Docker network).
    pub upstream_host: String,
}

impl TestPostgres {
    /// The primary: hostname [`POSTGRES_UPSTREAM_HOST`] on the test's network.
    pub async fn start(test_id: String) -> anyhow::Result<Self> {
        Self::start_instance(&test_id, POSTGRES_UPSTREAM_HOST, &[]).await
    }

    /// Replica `index`: hostname `replica<index>` on the test's network (start the primary
    /// first; it creates the network).
    ///
    /// A real, independent Postgres server whose database has `default_transaction_read_only = on`,
    /// so a write sent to it fails exactly as on a hot standby ("cannot execute … in a
    /// read-only transaction"). It does not stream from the primary: tests create the tables
    /// they read on each instance, and a row written on the primary is not visible here.
    pub async fn start_replica(test_id: String, index: usize) -> anyhow::Result<Self> {
        let hostname = replica_host(index);
        let instance = Self::start_instance(&test_id, &hostname, &[]).await?;
        // Not a server flag: the image's init scripts run with those and would fail to create
        // the database. New sessions (all the gateway opens) pick this up immediately.
        let (client, connection) =
            tokio_postgres::connect(&instance.connection_string(), tokio_postgres::NoTls).await?;
        let task = tokio::spawn(connection);
        client
            .batch_execute(&format!(
                "ALTER DATABASE {} SET default_transaction_read_only = on",
                instance.database
            ))
            .await?;
        drop(client);
        let _ = task.await;
        Ok(instance)
    }

    async fn start_instance(
        test_id: &str,
        hostname: &str,
        extra_args: &[&str],
    ) -> anyhow::Result<Self> {
        let network = format!("pg-gateway-network-{}", test_id);
        let container_name = format!("pg-gateway-{hostname}-{}", test_id);
        let username = "ats1999".to_string();
        let password = "badboy".to_string();
        let database = "pg_gateway_test".to_string();

        let container = Postgres::default()
            .with_db_name(&database)
            .with_user(&username)
            .with_password(&password)
            .with_tag(postgres_tag())
            .with_network(network.clone())
            .with_container_name(container_name.clone())
            .with_hostname(hostname)
            // Every statement is logged with its backend pid (`log_line_prefix` = '%m [%p] '),
            // so tests can check which server connection ran what.
            .with_cmd(
                // `cluster_name` lets a client see which instance answered:
                // `SELECT current_setting('cluster_name')`.
                [
                    "-c",
                    "fsync=off",
                    "-c",
                    "log_statement=all",
                    "-c",
                    &format!("cluster_name={hostname}"),
                ]
                .into_iter()
                .map(str::to_string)
                .chain(extra_args.iter().map(|arg| arg.to_string()))
                .collect::<Vec<_>>(),
            )
            .start()
            .await?;

        // Under load Docker can report the container ready before its port mapping exists:
        // poll for it (deadline only matters when something is really wrong).
        // Safety net only: polling returns as soon as it's ready. Container start-up (initdb,
        // restart) can be slow on a loaded runner, and newer Postgres versions do more at init.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let port = loop {
            match container.get_host_port_ipv4(5432).await {
                Ok(port) => break port,
                Err(error) if std::time::Instant::now() < deadline => {
                    let _ = error;
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error.into()),
            }
        };

        let instance = Self {
            _container: container,
            host: "127.0.0.1".to_string(),
            port,
            username,
            password,
            database,
            network,
            container_name,
            upstream_host: hostname.to_string(),
        };
        instance.wait_until_accepting_logins().await?;
        Ok(instance)
    }

    /// "Ready" in the log isn't enough on Docker Desktop: the host port forward can still drop
    /// connections for a moment. Poll until a real login works.
    async fn wait_until_accepting_logins(&self) -> anyhow::Result<()> {
        // Safety net only: polling returns as soon as it's ready. Container start-up (initdb,
        // restart) can be slow on a loaded runner, and newer Postgres versions do more at init.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            match tokio_postgres::connect(&self.connection_string(), tokio_postgres::NoTls).await {
                Ok((client, connection)) => {
                    let task = tokio::spawn(connection);
                    // Distinct text: tests read the statement log (`SELECT 1` is the gateway's
                    // health check).
                    let ok = client.simple_query("SELECT 'harness-ready'").await.is_ok();
                    drop(client);
                    let _ = task.await;
                    if ok {
                        return Ok(());
                    }
                }
                Err(error) if std::time::Instant::now() >= deadline => {
                    return Err(anyhow::anyhow!("postgres never accepted a login: {error}"));
                }
                Err(_) => {}
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    pub fn connection_string(&self) -> String {
        format!(
            "host={} port={} user={} password={} dbname={}",
            self.host, self.port, self.username, self.password, self.database,
        )
    }

    /// Kill the server immediately (`docker stop -t 0`): its connections drop, like a crashed
    /// host. Note: after [`TestPostgres::start_again`] the host port can change, so don't use
    /// [`TestPostgres::connection_string`] on a restarted instance.
    pub async fn stop(&self) -> anyhow::Result<()> {
        Ok(self._container.stop_with_timeout(Some(0)).await?)
    }

    /// Start a stopped server again (same data directory, same name on the network).
    pub async fn start_again(&self) -> anyhow::Result<()> {
        Ok(self._container.start().await?)
    }

    /// Freeze every process (`docker pause`): connections stay open but nothing answers, like a
    /// hung host.
    pub async fn pause(&self) -> anyhow::Result<()> {
        Ok(self._container.pause().await?)
    }

    pub async fn unpause(&self) -> anyhow::Result<()> {
        Ok(self._container.unpause().await?)
    }

    /// Everything Postgres has logged so far (it logs to stderr).
    pub async fn logs(&self) -> anyhow::Result<String> {
        let stderr = self._container.stderr_to_vec().await?;
        let stdout = self._container.stdout_to_vec().await?;
        Ok(format!(
            "{}{}",
            String::from_utf8_lossy(&stderr),
            String::from_utf8_lossy(&stdout)
        ))
    }

    /// Statements Postgres has logged so far (`log_statement = all`), in order.
    pub async fn statements(&self) -> anyhow::Result<Vec<LoggedStatement>> {
        Ok(pg_log::parse(&self.logs().await?))
    }

    /// Write this instance's logs as `<name>.stdout.log` / `<name>.stderr.log`.
    pub async fn dump_logs(&self, directory: &std::path::Path, name: &str) -> anyhow::Result<()> {
        let stdout = self._container.stdout_to_vec().await?;
        let stderr = self._container.stderr_to_vec().await?;

        tokio::fs::write(directory.join(format!("{name}.stdout.log")), stdout).await?;
        tokio::fs::write(directory.join(format!("{name}.stderr.log")), stderr).await?;

        Ok(())
    }
}
