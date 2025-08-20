use thiserror::Error;

#[derive(Error, Debug)]
pub enum NetworkError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Connection timeout")]
    Timeout,

    #[error("Peer disconnected: {peer_id}")]
    PeerDisconnected { peer_id: String },

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Channel error: {0}")]
    Channel(String),

    #[error("Pool exhausted")]
    PoolExhausted,

    #[error("Invalid response format")]
    InvalidResponse,

    #[error("Database error: {0}")]
    Database(String),

    #[error("Peer limit reached")]
    PeerLimitReached,
}

pub type NetworkResult<T> = Result<T, NetworkError>;
