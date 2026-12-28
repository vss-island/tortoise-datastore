use thiserror::Error;

#[derive(Error, Debug)]
pub enum DatastoreError {
    #[error("Parsing error")]
    Serde(#[from] serde_json::Error),

    #[error("IO error")]
    IO(#[from] std::io::Error),

    #[error("Join error")]
    Join(#[from] tokio::task::JoinError),

    #[error("Damaged data file {0}")]
    Corrupt(String),

    #[error("Write failed: {0}")]
    WriteFailed(String),
}

pub type Result<T> = std::result::Result<T, DatastoreError>;
