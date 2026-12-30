use thiserror::Error;

use crate::client::ClientError;
use crate::datastore::MAX_KEY_LEN;

#[derive(Error, Debug)]
pub enum DatastoreError {
    #[error("Parsing error")]
    Serde(#[from] serde_json::Error),

    #[error("IO error: {0}")]
    IO(#[from] std::io::Error),

    #[error("Join error")]
    Join(#[from] tokio::task::JoinError),

    #[error("Damaged data file {0}")]
    Corrupt(String),

    #[error("Write failed: {0}")]
    WriteFailed(String),

    #[error("There is no branch named {0}")]
    NoBranch(String),

    #[error("There already is a branch named {0}")]
    BranchExists(String),

    #[error("The branch that {0} was made from has been deleted")]
    NoParent(String),

    #[error("The main branch can't be merged or deleted, and doesn't expire")]
    MainBranch,

    #[error("Branch names have 1 to 100 letters, digits, dots, dashes and underscores, and no dot at the start")]
    BranchName,

    #[error("Keys must have 1 to {MAX_KEY_LEN} bytes")]
    KeyLength,

    #[error("Keys can't start with a NUL character")]
    ReservedKey,

    #[error("That is not a version. Pass one exactly as the server returned it")]
    InvalidVersion,

    #[error("That is not a position. Pass one exactly as KV.CHANGES returned it")]
    InvalidPosition,

    #[error("What changed since then is not known any more. Get a new position, and then read what you need again")]
    OldPosition,

    #[error("invalid vector specification: 1 to 32768 finite numbers are needed")]
    InvalidVector,

    #[error("Attributes must be a JSON object, or empty")]
    InvalidAttributes,

    #[error("syntax error in FILTER expression near: {0}")]
    InvalidFilter(String),

    #[error(
        "The text to search for must have 1 to {} different words",
        crate::Words::MAX
    )]
    InvalidWords,

    #[error("Vector dimension mismatch - got {got} but set has {expected}")]
    Dimensions { got: usize, expected: usize },

    #[error("The name of a vector set must have 1 to 8192 bytes, and no NUL character")]
    SetName,

    #[error("The vector set was made by a later version of Tortoise")]
    UnknownSet,

    #[error("The field and the prefix of an index can have up to 1024 bytes each")]
    IndexName,

    #[error("A branch can have up to 16 indexes. Drop one first")]
    TooManyIndexes,

    #[error("The index or its branch was changed by somebody else meanwhile. Look at INDEX.LIST and try again")]
    IndexChanged,

    #[error("The work was stopped, because nobody waits for it any more")]
    Stopped,

    #[error("The key {0} is changed more than once in the same update")]
    RepeatedKey(String),

    #[error("Tokens need a server that was started with TORTOISE_ADMIN_TOKEN")]
    NoAdminToken,

    #[error("Set TORTOISE_BACKUP_DIR and restart the server to make backups")]
    NoBackupFolder,

    #[error("Another backup is running")]
    BackupRunning,

    #[error("The time until something expires must be a number of seconds above 0")]
    Lifetime,

    #[error("This server is a copy of another one, so only that one can make changes")]
    Follower,

    #[error(
        "This folder has data of its own. A server that follows another one needs an empty folder"
    )]
    OwnData,

    #[error("The two servers have different histories, or the copy has changes that the other one has lost. Use the copy instead, or start it again with an empty folder")]
    OtherHistory,

    #[error("The copy has changes that this server has lost. Use the copy instead, or start it again with an empty folder")]
    CopyIsAhead,

    #[error("Could not get random bytes: {0}")]
    Random(String),
}

impl From<ClientError> for DatastoreError {
    fn from(e: ClientError) -> DatastoreError {
        match e {
            ClientError::Connection(e) => e.into(),
            refused => std::io::Error::other(format!("it answered: {refused}")).into(),
        }
    }
}

pub type Result<T> = std::result::Result<T, DatastoreError>;
