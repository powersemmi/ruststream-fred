//! An envelope as the broker's route table holds it, beside envelopes of other types.
//!
//! The default publisher writes each name the way the subscription reading it reads, and which
//! envelope that is depends on a subscription that opens at runtime, so the table holds a value
//! that names the envelope instead of its type. The broker's own envelope is written through the
//! publisher's type parameter and each built-in one by its variant, by a direct call. An envelope
//! of the service's own is held by the subscription's value of it, behind a pointer.

use std::any::{Any, TypeId, type_name};
#[cfg(feature = "testing")]
use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::sync::Arc;

#[cfg(feature = "testing")]
use bytes::Bytes;
use ruststream::HeaderMap;
#[cfg(feature = "cbor")]
use ruststream::codec::CborCodec;
#[cfg(feature = "json")]
use ruststream::codec::JsonCodec;
#[cfg(feature = "msgpack")]
use ruststream::codec::MsgpackCodec;

#[cfg(any(feature = "json", feature = "cbor", feature = "msgpack"))]
use super::Framed;
#[cfg(feature = "testing")]
use super::{Body, EntryBody};
use super::{Envelope, EnvelopeChoice, FastStream, Inherited, NoOp, RustStream, SealError};
use crate::error::RedisError;

/// [`Envelope`] without the parts a pointer cannot hold: its value writes a name whose envelope
/// the broker's table does not name by type.
pub(crate) trait Wire: Send + Sync {
    /// [`Envelope::seal`].
    fn seal(
        &self,
        payload: &[u8],
        headers: &HeaderMap,
        value: &mut Vec<u8>,
    ) -> Result<(), SealError>;

    /// [`Envelope::seal_entry`].
    fn seal_entry(
        &self,
        payload: Vec<u8>,
        headers: &HeaderMap,
    ) -> Result<Vec<(String, Vec<u8>)>, SealError>;

    /// [`Envelope::CARRIES_HEADERS`].
    fn carries_headers(&self) -> bool;

    /// A value read through this envelope, as payload and headers.
    #[cfg(feature = "testing")]
    fn open(&self, value: Bytes) -> (Bytes, HeaderMap);

    /// An entry read through this envelope, as payload and headers.
    #[cfg(feature = "testing")]
    fn open_entry(&self, fields: HashMap<String, Vec<u8>>) -> (Bytes, HeaderMap);
}

impl<Env: Envelope> Wire for Env {
    fn seal(
        &self,
        payload: &[u8],
        headers: &HeaderMap,
        value: &mut Vec<u8>,
    ) -> Result<(), SealError> {
        Envelope::seal(self, payload, headers, value)
    }

    fn seal_entry(
        &self,
        payload: Vec<u8>,
        headers: &HeaderMap,
    ) -> Result<Vec<(String, Vec<u8>)>, SealError> {
        Envelope::seal_entry(self, payload, headers)
    }

    fn carries_headers(&self) -> bool {
        Env::CARRIES_HEADERS
    }

    // The clone is the value a delivery body holds; an envelope is a small value.
    #[cfg(feature = "testing")]
    fn open(&self, value: Bytes) -> (Bytes, HeaderMap) {
        let body = Body::open(self.clone(), value);
        (
            Bytes::copy_from_slice(body.payload()),
            body.headers("").clone(),
        )
    }

    #[cfg(feature = "testing")]
    fn open_entry(&self, fields: HashMap<String, Vec<u8>>) -> (Bytes, HeaderMap) {
        let body = EntryBody::open(self.clone(), fields, None);
        (
            Bytes::copy_from_slice(body.payload()),
            body.headers("").clone(),
        )
    }
}

/// An envelope of the service's own, and what two of them are compared by: `Envelope` promises no
/// equality of values.
pub(crate) struct Service<Held: ?Sized = dyn Wire> {
    of: TypeId,
    name: &'static str,
    /// Whether it has the broker's own type, which a subscription naming no envelope reads.
    brokers_type: bool,
    envelope: Held,
}

/// The envelope a subscription recorded for the names it reads.
#[derive(Clone)]
pub(crate) enum Framing {
    /// The broker's own envelope, whatever its type.
    Own,
    RustStream,
    FastStream,
    NoOp,
    #[cfg(feature = "json")]
    FramedJson,
    #[cfg(feature = "cbor")]
    FramedCbor,
    #[cfg(feature = "msgpack")]
    FramedMsgpack,
    /// An envelope of the service's own, with the subscription's value of it.
    Service(Arc<Service>),
}

impl Debug for Framing {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Own => "Own",
            Self::RustStream => "RustStream",
            Self::FastStream => "FastStream",
            Self::NoOp => "NoOp",
            #[cfg(feature = "json")]
            Self::FramedJson => "FramedJson",
            #[cfg(feature = "cbor")]
            Self::FramedCbor => "FramedCbor",
            #[cfg(feature = "msgpack")]
            Self::FramedMsgpack => "FramedMsgpack",
            Self::Service(service) => service.name,
        })
    }
}

/// Runs `$call` on the envelope behind `$framing`, the broker's own being `$own`: by type, and
/// through [`Wire`] for one of the service's own.
macro_rules! dispatch {
    ($framing:expr, $own:expr, $envelope:ident => $call:expr) => {
        match $framing {
            Framing::Own => {
                let $envelope = $own;
                $call
            }
            Framing::RustStream => {
                let $envelope = &RustStream;
                $call
            }
            Framing::FastStream => {
                let $envelope = &FastStream;
                $call
            }
            Framing::NoOp => {
                let $envelope = &NoOp;
                $call
            }
            #[cfg(feature = "json")]
            Framing::FramedJson => {
                let $envelope = &Framed::new(JsonCodec);
                $call
            }
            #[cfg(feature = "cbor")]
            Framing::FramedCbor => {
                let $envelope = &Framed::new(CborCodec);
                $call
            }
            #[cfg(feature = "msgpack")]
            Framing::FramedMsgpack => {
                let $envelope = &Framed::new(MsgpackCodec);
                $call
            }
            Framing::Service(service) => {
                let $envelope = &service.envelope;
                $call
            }
        }
    };
}

impl Framing {
    /// How the table holds `envelope`, which a subscription naming `Choice` reads through on a
    /// broker whose own envelope is `Own`.
    ///
    /// A subscription that names none reads the broker's value. A service's own envelope is held
    /// by the subscription's value even when the broker has one of the same type: two values of
    /// one type may write differently.
    pub(crate) fn of<Own: Envelope, Choice: EnvelopeChoice<Own>>(
        envelope: &Choice::Envelope,
    ) -> Self {
        if TypeId::of::<Choice>() == TypeId::of::<Inherited>() {
            return Self::Own;
        }
        let of = TypeId::of::<Choice::Envelope>();
        let brokers_type = of == TypeId::of::<Own>();
        match Self::built_in(envelope) {
            Some(_) if brokers_type => Self::Own,
            Some(framing) => framing,
            None => Self::Service(Arc::new(Service {
                of,
                name: type_name::<Choice::Envelope>(),
                brokers_type,
                envelope: envelope.clone(),
            })),
        }
    }

    /// The variant of an envelope this crate has.
    fn built_in(envelope: &dyn Any) -> Option<Self> {
        if envelope.is::<RustStream>() {
            return Some(Self::RustStream);
        }
        if envelope.is::<FastStream>() {
            return Some(Self::FastStream);
        }
        if envelope.is::<NoOp>() {
            return Some(Self::NoOp);
        }
        #[cfg(feature = "json")]
        if envelope.is::<Framed<JsonCodec>>() {
            return Some(Self::FramedJson);
        }
        #[cfg(feature = "cbor")]
        if envelope.is::<Framed<CborCodec>>() {
            return Some(Self::FramedCbor);
        }
        #[cfg(feature = "msgpack")]
        if envelope.is::<Framed<MsgpackCodec>>() {
            return Some(Self::FramedMsgpack);
        }
        None
    }

    /// Whether two subscriptions recording these can share a name.
    ///
    /// Envelopes of a service's own are compared by type, so a service with two values of one type
    /// on a name starts; the route table picks the one that writes.
    pub(crate) fn writes_like(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Own, Self::Own)
            | (Self::RustStream, Self::RustStream)
            | (Self::FastStream, Self::FastStream)
            | (Self::NoOp, Self::NoOp) => true,
            #[cfg(feature = "json")]
            (Self::FramedJson, Self::FramedJson) => true,
            #[cfg(feature = "cbor")]
            (Self::FramedCbor, Self::FramedCbor) => true,
            #[cfg(feature = "msgpack")]
            (Self::FramedMsgpack, Self::FramedMsgpack) => true,
            (Self::Service(a), Self::Service(b)) => a.of == b.of,
            (Self::Own, Self::Service(service)) | (Self::Service(service), Self::Own) => {
                service.brokers_type
            }
            _ => false,
        }
    }

    /// Whether the envelope behind this framing, the broker's own being `own`, carries headers.
    pub(crate) fn carries_headers<Own: Envelope>(&self, own: &Own) -> bool {
        dispatch!(self, own, envelope => Wire::carries_headers(envelope))
    }

    /// The value `payload` and `headers` make for `destination`.
    pub(crate) fn seal<Own: Envelope>(
        &self,
        own: &Own,
        destination: &str,
        payload: &[u8],
        headers: &HeaderMap,
    ) -> Result<Vec<u8>, RedisError> {
        let mut value = Vec::with_capacity(payload.len());
        dispatch!(self, own, envelope => Wire::seal(envelope, payload, headers, &mut value))
            .map_err(|err| RedisError::seal(destination, err))?;
        Ok(value)
    }

    /// The stream entry `payload` and `headers` make for `destination`.
    pub(crate) fn seal_entry<Own: Envelope>(
        &self,
        own: &Own,
        destination: &str,
        payload: Vec<u8>,
        headers: &HeaderMap,
    ) -> Result<Vec<(String, Vec<u8>)>, RedisError> {
        dispatch!(self, own, envelope => Wire::seal_entry(envelope, payload, headers))
            .map_err(|err| RedisError::seal(destination, err))
    }

    /// A value read through this envelope, as payload and headers.
    #[cfg(feature = "testing")]
    pub(crate) fn open<Own: Envelope>(&self, own: &Own, value: Bytes) -> (Bytes, HeaderMap) {
        dispatch!(self, own, envelope => Wire::open(envelope, value))
    }

    /// An entry read through this envelope, as payload and headers.
    #[cfg(feature = "testing")]
    pub(crate) fn open_entry<Own: Envelope>(
        &self,
        own: &Own,
        fields: HashMap<String, Vec<u8>>,
    ) -> (Bytes, HeaderMap) {
        dispatch!(self, own, envelope => Wire::open_entry(envelope, fields))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::{Location, SealError};

    /// A custom envelope, as a service defines one.
    #[derive(Debug, Clone, Copy)]
    struct Custom;

    impl Envelope for Custom {
        const CONTENT_TYPE: &'static str = "text/plain";

        fn locate(&self, _value: &[u8]) -> Location {
            Location::Bare
        }

        fn headers(&self, _value: &[u8]) -> Option<HeaderMap> {
            Some(HeaderMap::new())
        }

        fn seal(
            &self,
            payload: &[u8],
            _: &HeaderMap,
            value: &mut Vec<u8>,
        ) -> Result<(), SealError> {
            value.extend_from_slice(payload);
            Ok(())
        }
    }

    /// What the table holds when a subscription names `Env` on a broker whose own is `Own`.
    fn named<Own: Envelope, Env: Envelope>(envelope: &Env) -> Framing {
        Framing::of::<Own, Env>(envelope)
    }

    #[test]
    fn the_brokers_own_envelope_and_the_built_ins_are_held_by_variant() {
        use Framing as F;

        assert!(matches!(F::of::<Custom, Inherited>(&Custom), Framing::Own));
        assert!(matches!(named::<FastStream, _>(&FastStream), F::Own));
        assert!(matches!(named::<RustStream, _>(&FastStream), F::FastStream));
        assert!(matches!(named::<RustStream, _>(&NoOp), F::NoOp));
        assert!(matches!(named::<FastStream, _>(&RustStream), F::RustStream));
        assert!(matches!(named::<Custom, _>(&Custom), F::Service(_)));
        assert!(matches!(named::<RustStream, _>(&Custom), F::Service(_)));
        #[cfg(feature = "json")]
        assert!(matches!(
            named::<RustStream, _>(&Framed::new(JsonCodec)),
            F::FramedJson
        ));
    }

    /// A service's envelope of the broker's type shares a name with an inherited one, in either
    /// order, and with no other.
    #[test]
    fn a_service_envelope_writes_like_its_own_type() {
        let brokers = named::<Custom, _>(&Custom);
        let foreign = named::<RustStream, _>(&Custom);

        assert!(brokers.writes_like(&Framing::Own));
        assert!(Framing::Own.writes_like(&brokers));
        assert!(brokers.writes_like(&foreign));
        assert!(!foreign.writes_like(&Framing::Own));
        assert!(!Framing::Own.writes_like(&foreign));
        assert!(!foreign.writes_like(&Framing::NoOp));
    }

    #[test]
    fn a_held_envelope_writes_as_its_type_does() {
        let mut headers = HeaderMap::new();
        headers.insert("tenant", "acme");
        let mut direct = Vec::new();
        Envelope::seal(&FastStream, b"{}", &headers, &mut direct).expect("the frame");

        let held = Framing::FastStream
            .seal(&RustStream, "jobs", b"{}", &headers)
            .expect("the frame");

        assert_eq!(held, direct);
    }
}
