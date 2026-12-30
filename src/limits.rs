use std::time::Duration;

use tokio::sync::{Semaphore, SemaphorePermit};

/// How long a client may take to send a command.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

/// How many conditions, and how many changes, one update can have. The writer thread looks up
/// each of their keys while other writes wait.
pub(crate) const MAX_KEYS: usize = 1000;
pub(crate) const MAX_VALUE_LEN: usize = 4 * 1024 * 1024;
/// The most that the arguments of one command can take up: the largest value, and some room for
/// its key and options.
pub(crate) const MAX_COMMAND_BYTES: usize = MAX_VALUE_LEN + 64 * 1024;
/// Enough for the largest update, in which each of 1,000 conditions and changes has 3 arguments.
pub(crate) const MAX_ARGUMENTS: usize = 8 * 1024;
/// How long a client may take to send a token. Those without one take up places that others need.
pub(crate) const TOKEN_TIMEOUT: Duration = Duration::from_secs(10);

/// How much work the server takes on at once. Refusing more at once keeps memory bounded, and the
/// requests that were accepted fast.
pub struct Limits {
    requests: Semaphore,
    command_timeout: Duration,
}

impl Limits {
    pub fn new(max_requests: usize) -> Limits {
        Limits {
            requests: Semaphore::new(max_requests.min(Semaphore::MAX_PERMITS)),
            command_timeout: COMMAND_TIMEOUT,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_timeout(max_requests: usize, command_timeout: Duration) -> Limits {
        Limits {
            command_timeout,
            ..Limits::new(max_requests)
        }
    }

    /// How long a client may take to send a command.
    pub(crate) fn command_timeout(&self) -> Duration {
        self.command_timeout
    }

    /// The place of one request, until it is dropped. `None` if all are taken.
    pub(crate) fn try_start(&self) -> Option<SemaphorePermit<'_>> {
        self.requests.try_acquire().ok()
    }
}
