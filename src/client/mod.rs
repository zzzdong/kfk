mod admin;
mod factory;
mod types;

pub use admin::*;
pub use factory::*;
pub use types::*;

/// Unified CLI error with process exit-code semantics.
///
/// Exit codes follow `docs/design.md`:
/// - 1: general error
/// - 2: configuration error
/// - 3: connection error
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error("Connection failed: {0}")]
    Connection(String),

    #[error("Kafka error: {0}")]
    Kafka(#[from] kafka_client::KafkaError),

    #[error("Config error: {0}")]
    Config(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Other(String),
}

impl CliError {
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Config(_) => 2,
            Self::Connection(_) => 3,
            Self::Kafka(_) | Self::Io(_) | Self::Other(_) => 1,
        }
    }

    pub fn config(message: impl Into<String>) -> Self {
        Self::Config(message.into())
    }

    pub fn connection(message: impl Into<String>) -> Self {
        Self::Connection(message.into())
    }
}

impl From<String> for CliError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for CliError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_string())
    }
}

/// Common result type for CLI operations
pub type CliResult<T> = Result<T, CliError>;
