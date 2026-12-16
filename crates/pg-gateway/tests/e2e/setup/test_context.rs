use anyhow::Result;
use std::path::PathBuf;

use super::{gateway::TestGateway, postgres::TestPostgres};

pub struct TestContext {
    /// The primary.
    pub postgres: TestPostgres,
    /// `replicas[i]` is reachable from the gateway as host `replica<i>`.
    pub replicas: Vec<TestPostgres>,
    pub gateway: TestGateway,
    test_name: String,
}

impl TestContext {
    pub async fn start(
        test_name: &str,
        postgres: TestPostgres,
        replicas: Vec<TestPostgres>,
        gateway: TestGateway,
    ) -> Result<Self> {
        Ok(Self {
            postgres,
            replicas,
            gateway,
            test_name: test_name.to_string(),
        })
    }

    pub async fn dump_logs(&self) -> Result<()> {
        let directory = PathBuf::from("test-logs").join(&self.test_name);

        tokio::fs::create_dir_all(&directory).await?;

        self.postgres.dump_logs(&directory, "postgres").await?;
        for (index, replica) in self.replicas.iter().enumerate() {
            replica
                .dump_logs(&directory, &format!("replica{index}"))
                .await?;
        }

        self.gateway.dump_logs(&directory).await?;

        Ok(())
    }
}
