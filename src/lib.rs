//! A key-value store and vector database with cheap branches. See README.md.
//!
//! `datastore` is the database, `commands` is what clients can ask of it, and `native` and `resp`
//! are the protocols in which they do so.

mod auth;
mod backups;
mod blocking;
mod client;
mod commands;
mod copying;
mod datastore;
mod error;
#[cfg(any(test, fuzzing))]
#[doc(hidden)]
pub mod fuzzing;
mod limits;
mod metrics;
mod native;
mod resp;
mod routes;
mod server;

pub use auth::{Access, AccessControl, AccessError, Caller, Scope};
pub use backups::BackupFolder;
pub use client::{Address, Client, ClientError};
pub use copying::{follow, Leader};
pub use datastore::{
    check_store, combine, first_page, key_range, Attributes, Branch, BranchInfo, BranchName,
    Change, ChangedKeys, Checked, Condition, Conflict, Definition, Distance, Edit, Element,
    Expected, Feed, FileStamp, FileToSend, Filter, Follower, Held, Hit, Indexed, Key, KeyVersion,
    LsmEngine, Mentions, MergeOptions, Merged, Nearest, OnConflict, Operations, Options, Page,
    PageLimit, Part, Position, Preview, ReservedKey, SavedBatch, SetName, Shape, Side, Snapshot,
    Stage, StoredIndex, Update, Updated, Value, Vector, VectorSet, Version, Words,
};
pub use error::Result;
pub use limits::Limits;
pub use native::{Answer, Refused};
pub use routes::configure;
pub use server::{Server, ServerMetrics, Store};
