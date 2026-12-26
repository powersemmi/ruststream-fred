//! Scripts on the in-process server: it runs the ones this crate sends, as the same steps over its
//! own state, and refuses any other.

use bytes::Bytes;
use fred::error::Error;
use fred::types::Value;
use tokio::time::Instant;

use super::args::{Args, bulk, bytes_of, int_of, server_error};
use super::{Server, State};
use crate::hold::renewal::{PROBE_SCRIPT, RENEW_SCRIPT};

/// What `SCRIPT LOAD` answers for the renewal script, in the shape of a SHA1.
const RENEWAL: &str = "0000000000000000000000000000000072656e77";

/// The refusal of a script or a function the server does not run.
pub(super) fn refused(name: &str) -> Error {
    server_error(format!(
        "ERR {name} is not available in process: the in-process Redis runs no scripts or \
         functions; test this handler against a real server"
    ))
}

impl State {
    /// `SCRIPT LOAD script`.
    pub(super) fn script(
        &mut self,
        sub: Option<&str>,
        args: &mut Args<'_>,
    ) -> Result<Value, Error> {
        let load = sub == Some("LOAD") || sub.is_none() && args.word("LOAD");
        if !load || args.text()? != RENEW_SCRIPT {
            return Err(refused("SCRIPT"));
        }
        self.renewal_loaded = true;
        Ok(Value::String(RENEWAL.into()))
    }

    /// `EVAL script numkeys key.. arg..`.
    pub(super) fn eval(
        &mut self,
        server: &Server,
        args: &mut Args<'_>,
        now: Instant,
    ) -> Result<Value, Error> {
        let script = args.text()?;
        // Every command of a renewal is open to the in-process client.
        if script == PROBE_SCRIPT {
            return Ok(Value::String("".into()));
        }
        if script != RENEW_SCRIPT {
            return Err(refused("EVAL"));
        }
        // An `EVAL` leaves its script in the cache.
        self.renewal_loaded = true;
        self.renew(server, args, now)
    }

    /// `EVALSHA sha numkeys key.. arg..`.
    pub(super) fn evalsha(
        &mut self,
        server: &Server,
        args: &mut Args<'_>,
        now: Instant,
    ) -> Result<Value, Error> {
        if args.text()? != RENEWAL || !self.renewal_loaded {
            return Err(server_error(
                "NOSCRIPT No matching script. Please use EVAL.",
            ));
        }
        self.renew(server, args, now)
    }

    /// The steps of [`RENEW_SCRIPT`], from `numkeys` on.
    fn renew(
        &mut self,
        server: &Server,
        args: &mut Args<'_>,
        now: Instant,
    ) -> Result<Value, Error> {
        if args.int()? != 1 {
            return Err(server_error("ERR the renewal script takes one key"));
        }
        let key = args.bytes()?;
        let group = args.bytes()?;
        let consumer = args.bytes()?;
        let mut held = Vec::new();
        for [id, count, idle] in args.rest()?.as_chunks::<3>().0 {
            if !self.holds(&key, &group, &consumer, id, count, now)? {
                continue;
            }
            let claim = [
                bulk(key.clone()),
                bulk(group.clone()),
                bulk(consumer.clone()),
                Value::Integer(0),
                bulk(id.clone()),
                Value::String("IDLE".into()),
                bulk(idle.clone()),
                Value::String("JUSTID".into()),
            ];
            let claimed = self.xclaim(server, &mut Args::new("XCLAIM", &claim), now)?;
            if !claimed.into_array().is_empty() {
                held.push(bulk(id.clone()));
            }
        }
        Ok(Value::Array(held))
    }

    /// Whether `id` is still pending with `consumer` at the delivery count `count`.
    fn holds(
        &self,
        key: &Bytes,
        group: &Bytes,
        consumer: &Bytes,
        id: &Bytes,
        count: &Bytes,
        now: Instant,
    ) -> Result<bool, Error> {
        let row = [
            bulk(key.clone()),
            bulk(group.clone()),
            bulk(id.clone()),
            bulk(id.clone()),
            Value::Integer(1),
        ];
        let rows = self.xpending(&mut Args::new("XPENDING", &row), now)?;
        let Some(row) = rows.into_array().into_iter().next() else {
            return Ok(false);
        };
        let row = row.into_array();
        Ok(bytes_of(&row[1])? == *consumer
            && int_of(&bulk(count.clone())).is_ok_and(|count| Value::Integer(count) == row[3]))
    }
}
