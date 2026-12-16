use pg_gateway::GatewayConfig;

#[test]
fn hcl_round_trip() {
    let hcl_config = r#"
listen = "0.0.0.0:6432"
databases = {
  postgres = {
    primary = { host = "db-primary", port = 5432 }
    replicas = [{ host = "db-replica", port = 5432 }]
    pool_config = { max_connections = 40, pool_mode = "transaction" }
    userlist = [{ name = "app", password = "secret" }]
  }
}
"#;
    let config = GatewayConfig::from_hcl_str(hcl_config).unwrap();
    assert_eq!(config.listen, "0.0.0.0:6432");
    assert_eq!(config.databases["postgres"].primary.host, "db-primary");
    assert_eq!(config.databases["postgres"].replicas.len(), 1);
    assert_eq!(config.databases["postgres"].pool_config.pool_size, Some(40));
    assert_eq!(config.databases["postgres"].userlist.len(), 1);
    assert_eq!(
        config.primary_upstream("postgres").unwrap(),
        "db-primary:5432"
    );
}

#[test]
fn defaults_when_fields_omitted() {
    let config = GatewayConfig::from_hcl_str("").unwrap();
    assert_eq!(config.listen, "127.0.0.1:6432");
    assert!(config.databases.contains_key("postgres"));
    assert_eq!(
        config.primary_upstream("postgres").unwrap(),
        "127.0.0.1:5432"
    );
}

#[test]
fn rejects_unknown_database_lookup() {
    let config = GatewayConfig::default();
    assert!(config.primary_upstream("missing").is_err());
}

#[test]
fn rejects_invalid_min_pool_size() {
    let hcl_config = r#"
databases = {
  postgres = {
    primary = { host = "h", port = 5432 }
    pool_config = { max_connections = 5, min_pool_size = 10 }
  }
}
"#;
    assert!(GatewayConfig::from_hcl_str(hcl_config).is_err());
}

#[test]
fn user_allowlist() {
    let hcl_config = r#"
databases = {
  postgres = {
    primary = { host = "h", port = 5432 }
    userlist = [{ name = "alice", password = "alice" }]
  }
}
"#;
    let config = GatewayConfig::from_hcl_str(hcl_config).unwrap();
    assert!(config.allows_client("alice", "postgres"));
    assert!(!config.allows_client("bob", "postgres"));
}

const LAYERED: &str = r#"
pool_defaults = {
  pool_size = 100
  server_idle_timeout_seconds = 600
}
databases = {
  app = {
    primary = { host = "p", port = 5432, pool_config = { server_connect_timeout_seconds = 5 } }
    replicas = [
      { host = "r0", port = 5432, pool_config = { pool_size = 30 } },
      { host = "r1", port = 5432 },
    ]
    pool_config = { pool_size = 50, max_db_connections = 200, pool_mode = "transaction" }
    userlist = [
      { name = "reporting", password = "r", pool_config = { pool_size = 5, query_wait_timeout_seconds = 3 } },
      { name = "web", password = "w" },
    ]
  }
}
"#;

#[test]
fn layered_resolution_global_database_instance_user() {
    use pg_gateway::UpstreamTarget::{Primary, Replica};
    let config = GatewayConfig::from_hcl_str(LAYERED).unwrap();

    let web_primary = config.resolved_pool_for("web", "app", Primary).unwrap();
    assert_eq!(web_primary.pool_size, 50, "database beats pool_defaults");
    assert_eq!(
        web_primary.server_connect_timeout,
        Some(std::time::Duration::from_secs(5))
    );
    assert_eq!(web_primary.pool_mode, pg_gateway::PoolMode::Transaction);

    let web_r0 = config.resolved_pool_for("web", "app", Replica(0)).unwrap();
    assert_eq!(web_r0.pool_size, 30, "replica beats database");
    assert_eq!(
        web_r0.server_connect_timeout, None,
        "primary override doesn't leak to replicas"
    );

    let web_r1 = config.resolved_pool_for("web", "app", Replica(1)).unwrap();
    assert_eq!(
        web_r1.pool_size, 50,
        "replica without overrides inherits the database"
    );

    let reporting_r0 = config
        .resolved_pool_for("reporting", "app", Replica(0))
        .unwrap();
    assert_eq!(reporting_r0.pool_size, 5, "user beats replica");
    assert_eq!(
        reporting_r0.query_wait_timeout,
        Some(std::time::Duration::from_secs(3))
    );
    assert_eq!(
        reporting_r0.server_idle_timeout,
        Some(std::time::Duration::from_secs(600))
    );

    assert_eq!(config.upstream_addr("app", Replica(1)).unwrap(), "r1:5432");
    assert!(config.upstream_addr("app", Replica(2)).is_err());
}

#[test]
fn provenance_names_the_winning_layer() {
    use pg_gateway::{ConfigLayer, UpstreamTarget};
    let config = GatewayConfig::from_hcl_str(LAYERED).unwrap();
    let sources = config
        .pool_settings_with_sources("reporting", "app", UpstreamTarget::Replica(0))
        .unwrap();
    assert_eq!(sources["pool_size"].source, ConfigLayer::User);
    assert_eq!(
        sources["server_idle_timeout_seconds"].source,
        ConfigLayer::Global
    );
    assert_eq!(sources["max_db_connections"].source, ConfigLayer::Database);
    assert_eq!(
        sources["transaction_timeout_seconds"].source,
        ConfigLayer::Builtin
    );
    assert_eq!(sources["transaction_timeout_seconds"].value, "disabled");
}

#[test]
fn database_wide_settings_rejected_on_user_and_instance() {
    for snippet in [
        r#"userlist = [{ name = "u", password = "p", pool_config = { max_db_connections = 5 } }]"#,
        r#"primary = { host = "h", pool_config = { max_db_client_connections = 5 } }"#,
    ] {
        let primary = if snippet.starts_with("primary") {
            ""
        } else {
            r#"primary = { host = "h" }"#
        };
        let hcl = format!("databases = {{\n app = {{\n {primary}\n {snippet}\n }}\n}}");
        let err = GatewayConfig::from_hcl_str(&hcl).unwrap_err();
        assert!(format!("{err:#}").contains("database-wide"), "{err:#}");
    }
}

#[test]
fn merged_min_pool_size_cannot_exceed_merged_pool_size() {
    let hcl = r#"
databases = {
  app = {
    primary = { host = "h" }
    pool_config = { min_pool_size = 10 }
    userlist = [{ name = "u", password = "p", pool_config = { pool_size = 3 } }]
  }
}
"#;
    let err = GatewayConfig::from_hcl_str(hcl).unwrap_err();
    assert!(format!("{err:#}").contains("min_pool_size"), "{err:#}");
}

#[test]
fn reserve_pool_size_is_rejected() {
    let hcl = r#"
databases = {
  app = {
    primary = { host = "h" }
    pool_config = { reserve_pool_size = 5 }
  }
}
"#;
    let err = GatewayConfig::from_hcl_str(hcl).unwrap_err();
    assert!(format!("{err:#}").contains("reserve_pool_size"), "{err:#}");
}

#[test]
fn dbname_is_set_per_database_for_primary_and_replicas() {
    let config = GatewayConfig::from_hcl_str(
        r#"
databases = {
  app = {
    dbname   = "rule_executor"
    primary  = { host = "db-primary" }
    replicas = [{ host = "db-replica" }]
    pool_config = { pool_mode = "transaction" }
  }
}
"#,
    )
    .unwrap();
    assert_eq!(
        config.databases["app"].dbname.as_deref(),
        Some("rule_executor")
    );
    assert_eq!(config.upstream_dbname("app").unwrap(), "rule_executor");
}

#[test]
fn dbname_defaults_to_logical_name() {
    let config = GatewayConfig::from_hcl_str(
        r#"
databases = {
  app = { primary = { host = "db" } }
}
"#,
    )
    .unwrap();
    assert_eq!(config.databases["app"].dbname, None);
    assert_eq!(config.upstream_dbname("app").unwrap(), "app");
    assert!(config.upstream_dbname("missing").is_err());
}

#[test]
fn user_password_comes_from_the_database_userlist() {
    let config = GatewayConfig::from_hcl_str(
        r#"
databases = {
  app = {
    primary  = { host = "db" }
    userlist = [{ name = "svc", password = "s3cret" }]
  }
  other = {
    primary  = { host = "db" }
    userlist = [{ name = "svc", password = "different" }]
  }
}
"#,
    )
    .unwrap();
    assert_eq!(config.user_password("app", "svc"), Some("s3cret"));
    assert_eq!(config.user_password("other", "svc"), Some("different"));
    assert_eq!(config.user_password("app", "unknown"), None);
    assert_eq!(config.user_password("missing", "svc"), None);
}

#[test]
fn every_userlist_entry_needs_a_password() {
    for entry in [r#"{ name = "svc" }"#, r#"{ name = "svc", password = "" }"#] {
        let hcl = format!(
            "databases = {{\n  app = {{\n    primary  = {{ host = \"db\" }}\n    userlist = [{entry}]\n  }}\n}}\n"
        );
        let error = GatewayConfig::from_hcl_str(&hcl).expect_err("password is mandatory");
        assert!(
            error.to_string().contains("password is required"),
            "{error:#}"
        );
    }
}

#[test]
fn only_listed_users_with_passwords_are_allowed() {
    let config = GatewayConfig::from_hcl_str(
        r#"
databases = {
  app = {
    primary  = { host = "db" }
    userlist = [{ name = "svc", password = "s3cret" }]
  }
  empty = {
    primary = { host = "db" }
  }
}
"#,
    )
    .unwrap();
    assert!(config.allows_client("svc", "app"));
    assert!(!config.allows_client("other", "app"));
    assert!(
        !config.allows_client("svc", "empty"),
        "an empty userlist admits nobody"
    );
    assert!(!config.allows_client("svc", "missing"));
}

const ROUTED_DB: &str = r#"
databases = {
  app = {
    primary  = { host = "p" }
    replicas = [{ host = "r0" }, { host = "r1" }]
    pool_config = { pool_mode = "transaction" }
    userlist = [{ name = "u", password = "pw" }]
  }
}
"#;

#[test]
fn replicas_work_in_transaction_and_statement_mode() {
    assert!(GatewayConfig::from_hcl_str(ROUTED_DB).is_ok());
    let statement = ROUTED_DB.replace("\"transaction\"", "\"statement\"");
    assert!(GatewayConfig::from_hcl_str(&statement).is_ok());
    // Read routing is not a setting: it's on whenever there are replicas.
    let with_knob = ROUTED_DB.replace(
        r#"pool_mode = "transaction" }"#,
        r#"pool_mode = "transaction", read_routing = "auto" }"#,
    );
    assert!(GatewayConfig::from_hcl_str(&with_knob).is_err());
}

#[test]
fn replicas_in_session_mode_are_rejected_at_every_layer() {
    let expect_rejected = |hcl: &str| {
        let err = GatewayConfig::from_hcl_str(hcl).unwrap_err();
        assert!(
            format!("{err:#}").contains("has replicas, which need pool_mode"),
            "{err:#}"
        );
    };
    // Session is the default pool mode.
    expect_rejected(&ROUTED_DB.replace(r#"pool_config = { pool_mode = "transaction" }"#, ""));
    expect_rejected(&ROUTED_DB.replace("\"transaction\"", "\"session\""));
    // A user, the primary or one replica switching back to session mode.
    expect_rejected(&ROUTED_DB.replace(
        r#"{ name = "u", password = "pw" }"#,
        r#"{ name = "u", password = "pw", pool_config = { pool_mode = "session" } }"#,
    ));
    expect_rejected(&ROUTED_DB.replace(
        r#"primary  = { host = "p" }"#,
        r#"primary  = { host = "p", pool_config = { pool_mode = "session" } }"#,
    ));
    expect_rejected(&ROUTED_DB.replace(
        r#"{ host = "r1" }"#,
        r#"{ host = "r1", pool_config = { pool_mode = "session" } }"#,
    ));
}

#[test]
fn session_mode_without_replicas_is_fine() {
    let hcl = ROUTED_DB
        .replace(r#"replicas = [{ host = "r0" }, { host = "r1" }]"#, "")
        .replace("\"transaction\"", "\"session\"");
    assert!(GatewayConfig::from_hcl_str(&hcl).is_ok());
}

#[test]
fn traffic_classes_parse_in_order() {
    let config = GatewayConfig::from_hcl_str(
        r#"
traffic_classes = [
  { name = "reporting", users = ["reporting"], query_rate_limit = 2.5, query_rate_burst = 5 },
  { name = "dashboards", application_names = ["metabase"], max_active_queries = 3, mode = "shadow" },
  { name = "writes", databases = ["app"], statements = "write", max_active_queries = 10 },
]
databases = { app = { primary = { host = "p" } } }
"#,
    )
    .unwrap();
    let names: Vec<&str> = config
        .traffic_classes
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, ["reporting", "dashboards", "writes"]);
}

#[test]
fn invalid_traffic_classes_are_rejected() {
    let load = |classes: &str| {
        GatewayConfig::from_hcl_str(&format!(
            "traffic_classes = [{classes}]\ndatabases = {{ app = {{ primary = {{ host = \"p\" }} }} }}"
        ))
    };
    let expect = |classes: &str, needle: &str| {
        let err = format!("{:#}", load(classes).unwrap_err());
        assert!(err.contains(needle), "{classes}: {err}");
    };
    expect(
        r#"{ name = "a", max_active_queries = 1 }, { name = "a", max_active_queries = 2 }"#,
        "defined twice",
    );
    expect(
        r#"{ name = "a" }"#,
        "set query_rate_limit and/or max_active_queries",
    );
    expect(
        r#"{ name = "a", query_rate_limit = -1 }"#,
        "query_rate_limit must be",
    );
    expect(
        r#"{ name = "a", query_rate_limit = 1, query_rate_burst = 0 }"#,
        "query_rate_burst",
    );
    expect(
        r#"{ name = "has space", max_active_queries = 1 }"#,
        "name must be",
    );
    assert!(load(r#"{ name = "a", max_active_queries = 1, typo = 1 }"#).is_err());
    assert!(load(r#"{ name = "a", max_active_queries = 1, statements = "ddl" }"#).is_err());
}

#[test]
fn query_rate_limit_layers_and_is_rejected_on_an_instance() {
    let config = GatewayConfig::from_hcl_str(
        r#"
pool_defaults = { query_rate_limit = 100 }
databases = {
  app = {
    primary = { host = "p" }
    pool_config = { query_rate_limit = 10, query_rate_burst = 20 }
    userlist = [
      { name = "batch", password = "b", pool_config = { query_rate_limit = 0.5 } },
      { name = "web", password = "w" },
    ]
  }
}
"#,
    )
    .unwrap();
    let rate = |user: &str| {
        config
            .resolved_pool_for(user, "app", pg_gateway::UpstreamTarget::Primary)
            .unwrap()
            .query_rate
    };
    assert_eq!(rate("web"), Some((10.0, 20)));
    assert_eq!(rate("batch"), Some((0.5, 20)), "user rate, database burst");
    let err = GatewayConfig::from_hcl_str(
        r#"databases = { app = { primary = { host = "p", pool_config = { query_rate_limit = 1 } } } }"#,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("can't be set on one instance"),
        "{err:#}"
    );
}
