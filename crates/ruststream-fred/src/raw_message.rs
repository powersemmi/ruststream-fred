//! A message a test publishes as the bytes it names, shared by the unit tests and the suite.

use ruststream::{Outgoing, Serialized};

/// Bytes that leave as they are, to the destination the call site names.
#[derive(Outgoing, Serialized)]
pub(crate) struct Raw(Vec<u8>);

/// The message carrying `body`.
pub(crate) fn raw(body: impl AsRef<[u8]>) -> Raw {
    Raw(body.as_ref().to_vec())
}
