use std::println;

use anyhow::Result;
use testcontainers_modules::testcontainers::{
    core::{IntoContainerPort, WaitFor}, runners::AsyncRunner, ContainerAsync, GenericImage, ImageExt,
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
        let config =
            super::config::update_config(config, &postgres.upstream_host, 5432)?;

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

        let host = container.get_host().await?.to_string();
        let port = container.get_host_port_ipv4(GATEWAY_PORT.tcp()).await?;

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
