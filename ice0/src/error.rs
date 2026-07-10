//! Error types for ice

use thiserror::Error;


/// Ice result type alias (for backward compatibility)
pub type IceResult<T> = std::result::Result<T, Error>;

/// Ice error type alias (for backward compatibility)
pub type IceError = Error;

/// Ice RPC errors
#[derive(Error, Debug)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Remote error: {0}")]
    Remote(String),

    #[error("Method not found: {0}")]
    NotFound(String),

    #[error("Stream error: {0}")]
    Stream(String),

    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Timeout")]
    Timeout,

    #[error("Cancelled")]
    Cancelled,

    #[error("Transport closed")]
    TransportClosed,
}

impl Error {
    /// Check if error is retryable
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Error::Io(_) | Error::Connection(_) | Error::Timeout | Error::TransportClosed
        )
    }
}
