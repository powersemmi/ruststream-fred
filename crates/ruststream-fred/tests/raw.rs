//! A body that is already the bytes to publish, for a case that publishes through the message
//! builder to a name it picks itself.

use ruststream::{Outgoing, Serialized};

#[derive(Outgoing, Serialized)]
pub(crate) struct Raw(Vec<u8>);

impl Raw {
    pub(crate) fn new(bytes: impl AsRef<[u8]>) -> Self {
        Self(bytes.as_ref().to_vec())
    }
}
