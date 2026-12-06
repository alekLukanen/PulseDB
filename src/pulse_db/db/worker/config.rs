use clap::Parser;
use serde::{Deserialize, Serialize};
use thiserror::Error;

// ---------------------------------------

#[derive(Debug, Error)]
pub enum WorkerArgsError {
    #[error("config_file path length must be non-zero")]
    ConfigFilePathLengthMustBeNonZero,
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
pub struct WorkerArgs {
    /// Path to a .json configuration file
    #[arg(long)]
    pub config_file: String,
}

impl WorkerArgs {
    pub fn validate(&self) -> Result<(), WorkerArgsError> {
        if self.config_file.len() == 0 {
            return Err(WorkerArgsError::ConfigFilePathLengthMustBeNonZero);
        }
        Ok(())
    }
}

// ---------------------------------------

#[derive(Debug, Error)]
pub enum WorkerConfigError {
    #[error("I/O error occurred: {0}")]
    Io(#[from] std::io::Error),
    #[error("Serde error occurred: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("data_dir must be non-empty")]
    DataDirIsEmpty,
    #[error("heartbeat_interval_ms must be greater than zero")]
    HeartbeatIntervalIsZero,
    #[error("heartbeat_missed_limit must be greater than zero")]
    HeartbeatMissedLimitIsZero,
    #[error("exchange_subscriber_buffer_batches must be greater than zero")]
    ExchangeSubscriberBufferIsZero,
    #[error("restart_backoff_base_ms must be greater than zero")]
    RestartBackoffBaseIsZero,
    #[error("restart_backoff_max_ms must be at least restart_backoff_base_ms")]
    RestartBackoffMaxBelowBase,
    #[error("task_input_buffer_batches must be greater than zero")]
    TaskInputBufferIsZero,
    #[error("insert_timeout_ms must be greater than zero")]
    InsertTimeoutIsZero,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LogLevel {
    DEBUG,
    INFO,
    WARN,
    ERROR,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub log_level: LogLevel,
    pub server_address: String,
    /// Directory holding the catalog manifest and table files.
    pub data_dir: String,

    /// Expected worker heartbeat interval.
    #[serde(default = "default_heartbeat_interval_ms")]
    pub heartbeat_interval_ms: u64,
    /// Missed heartbeats before a worker is lost.
    #[serde(default = "default_heartbeat_missed_limit")]
    pub heartbeat_missed_limit: u32,

    /// Per-subscriber exchange queue size, in batches.
    #[serde(default = "default_exchange_subscriber_buffer_batches")]
    pub exchange_subscriber_buffer_batches: usize,
    /// Delay before a failed task is restarted the first time; doubles per failure.
    #[serde(default = "default_restart_backoff_base_ms")]
    pub restart_backoff_base_ms: u64,
    /// Cap on the restart delay. A task that runs this long resets its backoff.
    #[serde(default = "default_restart_backoff_max_ms")]
    pub restart_backoff_max_ms: u64,
    /// Per-task input queue size, in batches.
    #[serde(default = "default_task_input_buffer_batches")]
    pub task_input_buffer_batches: usize,
    /// How long a one-shot `insert ... values` waits for input queue space before failing.
    #[serde(default = "default_insert_timeout_ms")]
    pub insert_timeout_ms: u64,
}

fn default_heartbeat_interval_ms() -> u64 {
    5000
}

fn default_heartbeat_missed_limit() -> u32 {
    3
}

fn default_exchange_subscriber_buffer_batches() -> usize {
    crate::pulse_db::exchange::DEFAULT_SUBSCRIBER_BUFFER_BATCHES
}

fn default_restart_backoff_base_ms() -> u64 {
    1000
}

fn default_restart_backoff_max_ms() -> u64 {
    60000
}

fn default_task_input_buffer_batches() -> usize {
    crate::pulse_db::input::DEFAULT_TASK_INPUT_BUFFER_BATCHES
}

fn default_insert_timeout_ms() -> u64 {
    crate::pulse_db::sql::DEFAULT_INSERT_TIMEOUT.as_millis() as u64
}

impl WorkerConfig {
    pub fn from_file(file_path: String) -> Result<Self, WorkerConfigError> {
        let file = std::fs::File::open(file_path)?;
        let reader = std::io::BufReader::new(file);

        let config: Self = serde_json::from_reader(reader)?;
        config.validate()?;

        Ok(config)
    }

    pub fn validate(&self) -> Result<(), WorkerConfigError> {
        if self.data_dir.is_empty() {
            return Err(WorkerConfigError::DataDirIsEmpty);
        }
        if self.heartbeat_interval_ms == 0 {
            return Err(WorkerConfigError::HeartbeatIntervalIsZero);
        }
        if self.heartbeat_missed_limit == 0 {
            return Err(WorkerConfigError::HeartbeatMissedLimitIsZero);
        }
        if self.exchange_subscriber_buffer_batches == 0 {
            return Err(WorkerConfigError::ExchangeSubscriberBufferIsZero);
        }
        if self.restart_backoff_base_ms == 0 {
            return Err(WorkerConfigError::RestartBackoffBaseIsZero);
        }
        if self.restart_backoff_max_ms < self.restart_backoff_base_ms {
            return Err(WorkerConfigError::RestartBackoffMaxBelowBase);
        }
        if self.task_input_buffer_batches == 0 {
            return Err(WorkerConfigError::TaskInputBufferIsZero);
        }
        if self.insert_timeout_ms == 0 {
            return Err(WorkerConfigError::InsertTimeoutIsZero);
        }
        Ok(())
    }

    pub fn heartbeat_interval(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.heartbeat_interval_ms)
    }

    pub fn restart_backoff_base(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.restart_backoff_base_ms)
    }

    pub fn restart_backoff_max(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.restart_backoff_max_ms)
    }

    pub fn insert_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.insert_timeout_ms)
    }

    pub fn log_level(&self) -> tracing::Level {
        match self.log_level {
            LogLevel::DEBUG => tracing::Level::DEBUG,
            LogLevel::INFO => tracing::Level::INFO,
            LogLevel::WARN => tracing::Level::WARN,
            LogLevel::ERROR => tracing::Level::ERROR,
        }
    }
}
