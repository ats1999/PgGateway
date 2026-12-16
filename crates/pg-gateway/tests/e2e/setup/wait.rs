//! Poll an observable condition with a deadline. Never sleep-then-assert.

use std::fmt::Debug;
use std::future::Future;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};

use super::{
    admin::{self, PoolState},
    pg_log::LoggedStatement,
    test_context::TestContext,
};

/// Safety net for every wait; only reached when a test is already failing.
pub const WAIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(100);

/// Poll `probe` until `want` holds for its value, then return it. Fails with the last value.
pub async fn wait_until<T, F, Fut>(what: &str, mut probe: F, want: impl Fn(&T) -> bool) -> Result<T>
where
    T: Debug,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let deadline = Instant::now() + WAIT;
    loop {
        let value = probe().await?;
        if want(&value) {
            return Ok(value);
        }
        if Instant::now() > deadline {
            bail!("never reached `{what}`; last state {value:?}");
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Poll the admin console until the `pg_gateway_test` primary pool reaches the wanted state.
pub async fn wait_for_pool(
    context: &TestContext,
    what: &str,
    want: impl Fn(&PoolState) -> bool,
) -> Result<PoolState> {
    wait_until(what, || admin::pool_state(&context.gateway), want).await
}

/// Same as [`wait_for_pool`], for one user's pool.
pub async fn wait_for_user_pool(
    context: &TestContext,
    user: &str,
    what: &str,
    want: impl Fn(&PoolState) -> bool,
) -> Result<PoolState> {
    wait_until(
        what,
        || admin::pool_state_for(&context.gateway, Some(user)),
        want,
    )
    .await
}

/// Poll Postgres' statement log until `sql` has been logged, then return the whole log.
pub async fn wait_for_logged(context: &TestContext, sql: &str) -> Result<Vec<LoggedStatement>> {
    let deadline = Instant::now() + WAIT;
    loop {
        let statements = context.postgres.statements().await?;
        if statements.iter().any(|s| s.sql == sql) {
            return Ok(statements);
        }
        if Instant::now() > deadline {
            bail!("Postgres never logged `{sql}`");
        }
        tokio::time::sleep(POLL).await;
    }
}
