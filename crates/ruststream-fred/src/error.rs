//! Error type returned by Redis broker operations.

use std::error::Error as StdError;

use thiserror::Error;

use crate::envelope::SealError;

/// Errors surfaced by the Redis broker implementation.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RedisError {
    /// Failed to establish or use the underlying `fred` connection.
    #[error("redis connection error: {0}")]
    Connect(#[source] Box<dyn StdError + Send + Sync>),

    /// Failed to publish (`XADD`) a message to a stream.
    #[error("redis publish error: {0}")]
    Publish(#[source] Box<dyn StdError + Send + Sync>),

    /// Failed to open a subscription (consumer-group creation or the first read).
    #[error("redis subscribe error: {0}")]
    Subscribe(#[source] Box<dyn StdError + Send + Sync>),

    /// A stream read (`XREADGROUP` / `XAUTOCLAIM`) or acknowledgement (`XACK`) failed.
    #[error("redis stream error: {0}")]
    Stream(#[source] Box<dyn StdError + Send + Sync>),

    /// The operation ran through a handle aliasing a connection that was already shut down
    /// ([`ConnectedBroker::shutdown`](ruststream::ConnectedBroker::shutdown)).
    ///
    /// The lifecycle ladder makes misuse by the owner of the connected broker a compile error;
    /// publishers handed out before the shutdown outlive it, so their operations report this
    /// instead of running against a dead pool.
    #[error("the redis broker connection is shut down")]
    ShutDown,

    /// `begin_transaction` was called while a transaction is already open on this publisher handle.
    #[error("a transaction is already open on this publisher handle")]
    TransactionBusy,

    /// `commit` or `abort` was called with no open transaction on this publisher handle.
    #[error("no transaction is open on this publisher handle")]
    NoTransaction,

    /// The supplied subscription descriptor combines fields in a way the broker cannot honour
    /// (for example a [`RedisStream`](crate::RedisStream) with no consumer group, or a bare-string
    /// subscription with no broker-wide default group).
    #[error("invalid subscribe options: {0}")]
    InvalidOptions(String),

    /// The connected server is older than the subscription's read mode needs.
    ///
    /// [`RedisStream::claiming`](crate::RedisStream::claiming) issues `XREADGROUP ... CLAIM`,
    /// which Redis 8.4.0 added. The check runs where the subscription resolves against the
    /// connected broker, once and before the first read, so the service fails at startup with
    /// both versions named instead of meeting a syntax error on its first message.
    ///
    /// The message is the whole error: it already names the subscription, the mode and the two
    /// versions, and a prefix would only repeat them.
    #[error("{0}")]
    ServerTooOld(String),

    /// A window of a `.pipeline()` subscription failed to send what it owed.
    ///
    /// Reported once, on the subscription's delivery stream, and the message names the
    /// subscription, how many commands the flush carried and how many failed. On the forms that
    /// settle, the entries whose settles failed stay pending in the group, or on the processing
    /// list; a `claiming` or `reclaim` subscription and a list recovery set deliver them again.
    #[error("{0}")]
    Flush(String),

    /// A message to `destination` does not fit the envelope it is published through: a header on
    /// [`NoOp`](crate::NoOp), a header longer than [`FastStream`](crate::FastStream)'s frame holds,
    /// or a document its codec cannot write.
    #[error("a message to `{destination}` cannot be published: {source}")]
    Seal {
        /// The stream, list or channel the message was published to.
        destination: String,
        /// What the envelope refused.
        #[source]
        source: SealError,
    },

    /// The broker's default publisher was asked to write `destination`, which a subscription reads
    /// through `envelope`, a service's own envelope beside a broker with another one. The default
    /// publisher writes only the broker's envelope and the built-in ones; a publish to such a
    /// name, a retry copy of its subscription included, names a policy with the envelope.
    #[error(
        "a message to `{destination}` cannot be published through the broker's default \
         publisher: its subscription reads through `{envelope}`, so name a publish policy with \
         that envelope (`out_retry(..)` for a retry copy)"
    )]
    Unrouted {
        /// The stream, list or channel the message was published to.
        destination: String,
        /// The type of the envelope the subscription reads through.
        envelope: &'static str,
    },
}

impl RedisError {
    /// Wraps a `fred` error as a [`RedisError::Stream`].
    pub(crate) fn stream(err: fred::error::Error) -> Self {
        Self::Stream(Box::new(err))
    }

    /// Wraps a `fred` error as a [`RedisError::Subscribe`].
    pub(crate) fn subscribe(err: fred::error::Error) -> Self {
        Self::Subscribe(Box::new(err))
    }

    /// The refusal of the envelope a message to `destination` was published through.
    pub(crate) fn seal(destination: &str, source: SealError) -> Self {
        Self::Seal {
            destination: destination.to_owned(),
            source,
        }
    }

    /// Wraps a `fred` error as a [`RedisError::Publish`].
    pub(crate) fn publish(err: fred::error::Error) -> Self {
        Self::Publish(Box::new(err))
    }
}
