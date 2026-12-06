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
