use anyhow::{Context, Result};
use hcl::{from_str, to_string, Value};

/// Gateway config: one primary, database `pg_gateway_test`, session mode.
pub const SINGLE_PRIMARY: &str = include_str!("../fixtures/gateway.single-primary.hcl");

pub fn update_config(config: &str, host: &str, port: u16) -> Result<String> {
    let mut config: Value = from_str(config).context("Failed to parse HCL configuration")?;

    let root = config.as_object_mut().context("Expected root HCL object")?;

    // Traverse databases.pg_gateway_test.primary
    let primary = root
        .get_mut("databases")
        .and_then(Value::as_object_mut)
        .and_then(|databases| databases.get_mut("pg_gateway_test"))
        .and_then(Value::as_object_mut)
        .and_then(|database| database.get_mut("primary"))
        .and_then(Value::as_object_mut)
        .context("Missing databases.pg_gateway_test.primary configuration")?;

    primary.insert("host".into(), Value::from(host));
    primary.insert("port".into(), Value::from(port));

    to_string(&config).context("Failed to serialize HCL configuration")
}

/// Set `overrides` on the HCL object at `path` (e.g. `["databases", "pg_gateway_test"]`; `[]`
/// is the root). Every object on the path must already exist in `config`.
pub fn with_settings(config: &str, path: &[&str], overrides: &[(&str, Value)]) -> Result<String> {
    let mut config: Value = from_str(config).context("parse gateway config")?;
    let mut object = config.as_object_mut().context("Expected root HCL object")?;
    for key in path {
        object = object
            .get_mut(*key)
            .and_then(Value::as_object_mut)
            .with_context(|| format!("config has no object at `{}`", path.join(".")))?;
    }
    for (key, value) in overrides {
        object.insert((*key).into(), value.clone());
    }
    to_string(&config).context("serialize gateway config")
}

/// Set keys in `databases.pg_gateway_test.pool_config` of the fixture.
pub fn with_pool_config(config: &str, overrides: &[(&str, Value)]) -> Result<String> {
    with_settings(
        config,
        &["databases", "pg_gateway_test", "pool_config"],
        overrides,
    )
}

/// Set keys in `pool_defaults` (the only layer known before startup, e.g. for
/// `client_login_timeout_seconds`).
pub fn with_pool_defaults(config: &str, overrides: &[(&str, Value)]) -> Result<String> {
    with_settings(config, &["pool_defaults"], overrides)
}

/// Parse an HCL expression, e.g. a `userlist` array literal.
pub fn hcl_value(expression: &str) -> Result<Value> {
    let body: Value = from_str(&format!("v = {expression}")).context("parse HCL expression")?;
    body.as_object()
        .and_then(|object| object.get("v"))
        .cloned()
        .context("HCL expression")
}
