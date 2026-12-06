use super::config::*;

#[test]
fn example_config_has_data_dir() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/config/db_worker_config.json"
    );
    let config = WorkerConfig::from_file(path.to_string()).unwrap();
    assert_eq!(config.data_dir, "data");
    assert_eq!(config.exchange_subscriber_buffer_batches, 16);
    assert_eq!(config.task_input_buffer_batches, 16);
}

#[test]
fn task_input_buffer_defaults_to_16_and_rejects_zero() {
    let mut config: WorkerConfig = serde_json::from_str(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001", "data_dir": "data"}"#,
    )
    .unwrap();
    assert_eq!(config.task_input_buffer_batches, 16);
    config.validate().unwrap();

    config.task_input_buffer_batches = 0;
    assert!(matches!(
        config.validate(),
        Err(WorkerConfigError::TaskInputBufferIsZero)
    ));
}

#[test]
fn exchange_subscriber_buffer_defaults_to_16() {
    let config: WorkerConfig = serde_json::from_str(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001", "data_dir": "data"}"#,
    )
    .unwrap();
    assert_eq!(config.exchange_subscriber_buffer_batches, 16);
    assert!(config.validate().is_ok());
}

#[test]
fn zero_exchange_subscriber_buffer_is_rejected() {
    let config: WorkerConfig = serde_json::from_str(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001", "data_dir": "data", "exchange_subscriber_buffer_batches": 0}"#,
    )
    .unwrap();
    assert!(matches!(
        config.validate(),
        Err(WorkerConfigError::ExchangeSubscriberBufferIsZero)
    ));
}

#[test]
fn empty_data_dir_is_rejected() {
    let config: WorkerConfig = serde_json::from_str(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001", "data_dir": ""}"#,
    )
    .unwrap();
    assert!(matches!(
        config.validate(),
        Err(WorkerConfigError::DataDirIsEmpty)
    ));
}

#[test]
fn missing_data_dir_is_rejected() {
    let res = serde_json::from_str::<WorkerConfig>(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001"}"#,
    );
    assert!(res.is_err());
}

#[test]
fn restart_backoff_defaults_and_validation() {
    let mut config: WorkerConfig = serde_json::from_str(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001", "data_dir": "data"}"#,
    )
    .unwrap();
    assert_eq!(config.restart_backoff_base_ms, 1000);
    assert_eq!(config.restart_backoff_max_ms, 60000);
    config.validate().unwrap();

    config.restart_backoff_max_ms = 500;
    assert!(matches!(
        config.validate(),
        Err(WorkerConfigError::RestartBackoffMaxBelowBase)
    ));
    config.restart_backoff_base_ms = 0;
    assert!(matches!(
        config.validate(),
        Err(WorkerConfigError::RestartBackoffBaseIsZero)
    ));
}

#[test]
fn insert_timeout_defaults_to_30s_and_rejects_zero() {
    let mut config: WorkerConfig = serde_json::from_str(
        r#"{"log_level": "INFO", "server_address": "0.0.0.0:7001", "data_dir": "data"}"#,
    )
    .unwrap();
    assert_eq!(config.insert_timeout_ms, 30000);
    assert_eq!(config.insert_timeout(), std::time::Duration::from_secs(30));
    config.validate().unwrap();

    config.insert_timeout_ms = 0;
    assert!(matches!(
        config.validate(),
        Err(WorkerConfigError::InsertTimeoutIsZero)
    ));
}
