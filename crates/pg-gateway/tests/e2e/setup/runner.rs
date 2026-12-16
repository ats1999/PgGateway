use anyhow::Result;
use std::{future::Future, sync::Arc};

use super::test_context::TestContext;

/// Run `test` against a fresh Postgres and a gateway started with `config` (gateway HCL, e.g.
/// [`super::config::SINGLE_PRIMARY`]; the upstream host/port are filled in here).
pub async fn run<F, Fut>(test_name: &str, config: &str, test: F) -> Result<()>
where
    F: FnOnce(Arc<TestContext>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    run_with_replicas(test_name, config, 0, test).await
}

/// [`run`] plus `replicas` replica instances (hosts `replica0`, `replica1`, …; see
/// [`super::postgres::TestPostgres::start_replica`]). The config names them itself, e.g.
/// `replicas = [{ host = "replica0" }]`.
pub async fn run_with_replicas<F, Fut>(
    test_name: &str,
    config: &str,
    replicas: usize,
    test: F,
) -> Result<()>
where
    F: FnOnce(Arc<TestContext>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let test_id = uuid::Uuid::new_v4().to_string();
    let postgres = super::postgres::TestPostgres::start(test_id.clone()).await?;
    let mut replica_instances = Vec::with_capacity(replicas);
    for index in 0..replicas {
        replica_instances
            .push(super::postgres::TestPostgres::start_replica(test_id.clone(), index).await?);
    }
    let gateway =
        super::gateway::TestGateway::start_single_primary(&postgres, test_id, config).await?;

    let context =
        Arc::new(TestContext::start(test_name, postgres, replica_instances, gateway).await?);

    let result = test(Arc::clone(&context)).await;

    if let Err(error) = &result {
        eprintln!("E2E test failed: {error:#}");

        if let Err(log_error) = context.dump_logs().await {
            eprintln!("Failed to dump container logs: {log_error:#}");
        }
    }

    result
}
