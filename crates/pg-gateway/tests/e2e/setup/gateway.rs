use anyhow::Result;
use testcontainers_modules::testcontainers::{
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
    ContainerAsync, GenericImage, ImageExt,
};

use super::postgres::TestPostgres;

const GATEWAY_IMAGE: &str = "pg-gateway";
const GATEWAY_TAG: &str = "latest";
const GATEWAY_PORT: u16 = 6432;

pub struct TestGateway {
    _container: ContainerAsync<GenericImage>,
    pub host: String,
    pub port: u16,
}

impl TestGateway {
    /// Start the gateway with `config` (single-primary HCL), pointed at `postgres`.
    pub async fn start_single_primary(
        postgres: &TestPostgres,
        test_id: String,
        config: &str,
    ) -> Result<Self> {
        // Gateway and Postgres share `postgres.network`. Upstream uses Docker DNS on the
        // internal port (5432), not host.docker.internal (breaks on Linux CI).
        let config = super::config::update_config(config, &postgres.upstream_host, 5432)?;

        Self::start(config, postgres.network.clone(), test_id).await
    }

    pub async fn start(config: String, network: String, test_id: String) -> Result<Self> {
        let container_name = format!("pg-gateway-{}", test_id);
        let container = GenericImage::new(GATEWAY_IMAGE, GATEWAY_TAG)
            .with_exposed_port(GATEWAY_PORT.tcp())
            // Ready only once it is accepting connections; otherwise a loaded host can hand
            // out the port mapping (or a test can connect) before the gateway listens.
            .with_wait_for(WaitFor::message_on_stdout("pg-gateway listening"))
            .with_env_var("PG_GATEWAY_CONFIG", "/etc/pg-gateway/config.hcl")
            .with_copy_to("/etc/pg-gateway/config.hcl", config.into_bytes())
            .with_env_var("NO_COLOR", "1")
            .with_env_var("CLICOLOR", "0")
            .with_network(network)
            .with_container_name(container_name)
            .start()
            .await?;

        // The port below is the IPv4 mapping, so connect over IPv4. `localhost` resolves to
        // both ::1 and 127.0.0.1 on Linux, and tokio-postgres retries the next address after
        // any failed login: a client the gateway refuses would log in twice.
        let host = match container.get_host().await?.to_string().as_str() {
            "localhost" => "127.0.0.1".to_string(),
            other => other.to_string(),
        };
        let port = container.get_host_port_ipv4(GATEWAY_PORT.tcp()).await?;
        wait_until_answering(&host, port).await?;

        Ok(Self {
            _container: container,
            host,
            port,
        })
    }

    /// Connect as `user` to logical database `dbname` through the gateway.
    pub fn connection_string_for(&self, user: &str, password: &str, dbname: &str) -> String {
        format!(
            "host={} port={} user={user} password={password} dbname={dbname}",
            self.host, self.port
        )
    }

    /// The gateway's listen address as seen from the test process (for raw TCP clients).
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    pub fn connection_string(&self) -> String {
        format!(
            "host={} port={} user=ats1999 password=badboy dbname=pg_gateway_test",
            self.host, self.port
        )
    }

    /// The gateway's admin console (users come from the fixture's `postgres` userlist).
    pub fn admin_connection_string(&self) -> String {
        format!(
            "host={} port={} user=ats1999 password=badboy dbname=pg_gateway",
            self.host, self.port
        )
    }

    pub async fn dump_logs(&self, directory: &std::path::Path) -> anyhow::Result<()> {
        let stdout = self._container.stdout_to_vec().await?;
        let stderr = self._container.stderr_to_vec().await?;

        tokio::fs::write(directory.join("gateway.stdout.log"), stdout).await?;
        tokio::fs::write(directory.join("gateway.stderr.log"), stderr).await?;

        Ok(())
    }
}

/// The "listening" log line isn't enough on Docker Desktop: the host port forward can still drop
/// connections for a moment. Poll until the gateway itself answers: it replies `N` to an
/// SSLRequest before anything else, without needing a valid login.
async fn wait_until_answering(host: &str, port: u16) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let ssl_request = [0u8, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];
    // Safety net only: polling returns as soon as it's ready. Container start-up (initdb,
    // restart) can be slow on a loaded runner, and newer Postgres versions do more at init.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let answered = async {
            let mut stream = tokio::net::TcpStream::connect((host, port)).await.ok()?;
            stream.write_all(&ssl_request).await.ok()?;
            let mut reply = [0u8; 1];
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                stream.read_exact(&mut reply),
            )
            .await
            .ok()?
            .ok()?;
            (reply[0] == b'N').then_some(())
        }
        .await;
        if answered.is_some() {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            anyhow::bail!("gateway at {host}:{port} never answered");
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}
