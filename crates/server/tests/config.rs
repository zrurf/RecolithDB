use std::fs;
use std::path::PathBuf;

use recolith_server::{Config, ConfigError, StorageSettings, WorkflowExecution};

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("recolith-config-{label}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp dir");

    path
}

#[test]
fn loads_config_and_resolves_relative_paths() {
    let dir = temp_dir("relative");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"
auth_token = "secret"
max_connections = 32

[storage]
backend = "fjall"
path = "data"

[tls]
certificate_chain = "certs/server.pem"
private_key = "certs/server.key"

[catalog]
bootstrap = "catalog.toml"

[backup]
directory = "backups"
auto_interval_secs = 60
auto_keep = 3

[ttl]
sweep_interval_secs = 5
batch_size = 25

[observability]
slow_query_threshold_ms = 100

[workflow]
execution = "async"
step_timeout_ms = 2500
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(
        config.listen_addr().expect("listen address").to_string(),
        "127.0.0.1:7420"
    );
    match &config.storage {
        StorageSettings::Fjall { path } => assert_eq!(path, &dir.join("data")),
        StorageSettings::Memory => panic!("unexpected memory backend"),
    }
    let tls = config.tls.as_ref().expect("tls");
    assert_eq!(tls.certificate_chain, dir.join("certs/server.pem"));
    assert_eq!(tls.private_key, dir.join("certs/server.key"));
    assert_eq!(
        config.catalog.bootstrap.as_ref().expect("bootstrap"),
        &dir.join("catalog.toml")
    );
    assert_eq!(
        config.backup.directory.as_ref().expect("backup directory"),
        &dir.join("backups")
    );
    assert_eq!(config.backup.auto_interval_secs, 60);
    assert_eq!(config.backup.auto_keep, 3);
    assert_eq!(config.ttl.sweep_interval_secs, 5);
    assert_eq!(config.ttl.batch_size, 25);
    assert_eq!(config.observability.slow_query_threshold_ms, 100);
    assert_eq!(config.workflow.execution, WorkflowExecution::Async);
    assert_eq!(config.workflow.step_timeout_ms, 2500);

    assert_eq!(config.server.max_connections, 32);
    let server = config.server_config().expect("server config");
    assert_eq!(server.auth_token.as_deref(), Some(b"secret".as_slice()));
    assert_eq!(server.max_connections, 32);
    assert!(server.tls.is_some());

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_unknown_configuration_fields() {
    let dir = temp_dir("unknown");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"
unexpected = true

[storage]
backend = "memory"
"#,
    )
    .expect("write config");

    assert!(matches!(
        Config::load(&config_path),
        Err(ConfigError::Parse { .. })
    ));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_insecure_remote_plaintext() {
    let dir = temp_dir("insecure");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "0.0.0.0:7420"
allow_plaintext_remote = true

[storage]
backend = "memory"
"#,
    )
    .expect("write config");

    assert!(matches!(
        Config::load(&config_path),
        Err(ConfigError::Invalid(_))
    ));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn accepts_remote_plaintext_with_auth_token() {
    let dir = temp_dir("remote-token");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "0.0.0.0:7420"
allow_plaintext_remote = true
auth_token = "secret"

[storage]
backend = "memory"
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(config.server.auth_token.as_deref(), Some("secret"));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn loads_token_authentication_configuration() {
    let dir = temp_dir("auth");
    let config_path = dir.join("recolith.toml");
    fs::write(dir.join("secret.hex"), "11".repeat(32)).expect("secret");
    fs::write(
        dir.join("roles.toml"),
        r#"
[[roles]]
name = "admin"
permissions = [{ keyspace = "*", collection = "*", actions = ["admin"] }]
"#,
    )
    .expect("roles");
    fs::write(dir.join("revoked.toml"), "hashes = []\n").expect("revocations");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[auth]
secret_file = "secret.hex"
roles_file = "roles.toml"
revoked_tokens_file = "revoked.toml"
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    let auth = config.auth.as_ref().expect("auth");
    assert_eq!(auth.secret_file, dir.join("secret.hex"));
    assert_eq!(
        auth.revoked_tokens_file.as_ref().expect("revocations"),
        &dir.join("revoked.toml")
    );
    let server = config.server_config().expect("server config");
    assert!(server.auth.is_some());

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn allows_disabling_slow_operation_logging() {
    let dir = temp_dir("slow-log-off");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[observability]
slow_query_threshold_ms = 0
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    let server = config.server_config().expect("server config");
    assert_eq!(server.slow_query_threshold_ms, 0);

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_zero_ttl_batch_size_when_sweeping() {
    let dir = temp_dir("ttl-batch");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[ttl]
sweep_interval_secs = 60
batch_size = 0
"#,
    )
    .expect("write config");

    assert!(matches!(
        Config::load(&config_path),
        Err(ConfigError::Invalid(_))
    ));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_backup_directory_that_is_a_file() {
    let dir = temp_dir("backup-file");
    let config_path = dir.join("recolith.toml");
    fs::write(dir.join("backups"), b"file").expect("backup path");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[backup]
directory = "backups"
auto_interval_secs = 60
auto_keep = 3
"#,
    )
    .expect("write config");

    assert!(matches!(
        Config::load(&config_path),
        Err(ConfigError::Invalid(_))
    ));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_auth_token_with_role_authentication() {
    let dir = temp_dir("auth-conflict");
    let config_path = dir.join("recolith.toml");
    fs::write(dir.join("secret.hex"), "11".repeat(32)).expect("secret");
    fs::write(
        dir.join("roles.toml"),
        r#"
[[roles]]
name = "admin"
permissions = [{ keyspace = "*", collection = "*", actions = ["admin"] }]
"#,
    )
    .expect("roles");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"
auth_token = "legacy"

[storage]
backend = "memory"

[auth]
secret_file = "secret.hex"
roles_file = "roles.toml"
"#,
    )
    .expect("write config");

    assert!(matches!(
        Config::load(&config_path),
        Err(ConfigError::Invalid(_))
    ));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn workflow_settings_default_to_sync_and_five_seconds() {
    let dir = temp_dir("workflow-default");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(config.workflow.execution, WorkflowExecution::Sync);
    assert_eq!(config.workflow.step_timeout_ms, 5_000);

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_unknown_workflow_settings() {
    let dir = temp_dir("workflow-unknown");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[workflow]
unknown = true
"#,
    )
    .expect("write config");

    let error = Config::load(&config_path).expect_err("reject unknown field");
    assert!(error.to_string().contains("unknown field"));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn loads_placement_settings() {
    let dir = temp_dir("placement");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[placement]
local_backend_id = 7
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(config.placement.local_backend_id, 7);

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn backup_auto_settings_default_to_disabled() {
    let dir = temp_dir("backup-default");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(config.backup.auto_interval_secs, 0);
    assert_eq!(config.backup.auto_keep, 5);

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn rejects_zero_auto_keep() {
    let dir = temp_dir("backup-zero-keep");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[backup]
directory = "backups"
auto_keep = 0
"#,
    )
    .expect("write config");

    let error = Config::load(&config_path).expect_err("reject zero keep");
    assert!(error.to_string().contains("auto_keep"));

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn loads_replication_settings() {
    let dir = temp_dir("replication");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[replication]
leader = "127.0.0.1:7421"
poll_interval_ms = 250
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(config.replication.leader.as_deref(), Some("127.0.0.1:7421"));
    assert_eq!(config.replication.poll_interval_ms, 250);

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn replication_settings_default_to_disabled() {
    let dir = temp_dir("replication-default");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert!(config.replication.leader.is_none());
    assert_eq!(config.replication.poll_interval_ms, 500);

    let _ = fs::remove_dir_all(dir);
}

#[test]
fn loads_replication_log_limit() {
    let dir = temp_dir("repl-log-limit");
    let config_path = dir.join("recolith.toml");
    fs::write(
        &config_path,
        r#"
[server]
listen = "127.0.0.1:7420"

[storage]
backend = "memory"

[replication]
max_log_entries = 5000
"#,
    )
    .expect("write config");

    let config = Config::load(&config_path).expect("load config");
    assert_eq!(config.replication.max_log_entries, 5000);

    let _ = fs::remove_dir_all(dir);
}
