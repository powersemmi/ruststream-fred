//! The one failure that says a command did not run: a cluster's redirect.
//!
//! The clients follow no redirect (see the broker's connection settings). A node that no longer
//! serves a slot refuses the command, the client reads the new slot map and then fails the command,
//! so running it again on the same client reaches the new owner. While the slot is still moving the
//! second run is refused too.

use std::future::Future;

use fred::error::{Error, ErrorKind};

/// Whether `err` is a command the server refused by redirecting it, so that nothing of it ran.
///
/// The client tells this only by its text.
pub(crate) fn refused(err: &Error) -> bool {
    *err.kind() == ErrorKind::Routing && err.details() == "Too many redirections."
}

/// Runs `command`, and once more when a redirect refused it.
///
/// `command` has to send to one client both times: that client has the new slot map.
pub(crate) async fn once<T, Fut>(command: impl Fn() -> Fut) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>>,
{
    again(command().await, command).await
}

/// `first`, or what `second` gives when `first` was refused by a redirect.
///
/// `second` runs the same command on the same client, once; it is not called otherwise, so the
/// arguments it needs are built only then.
pub(crate) async fn again<T, Fut>(
    first: Result<T, Error>,
    second: impl FnOnce() -> Fut,
) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>>,
{
    match first {
        Err(err) if refused(&err) => second().await,
        other => other,
    }
}
