//! How each subscription form settles inside a window.

use std::future::{Future, ready};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fred::clients::{Client, Pipeline, Pool};
use fred::error::Error;
use fred::interfaces::{KeysInterface, ListInterface, SortedSetsInterface, StreamsInterface};
use fred::types::Value;
use futures::future::join;
use ruststream::{AckError, IncomingMessage};
use tokio::time::Instant;

use super::window::{Form, Segment, Sent};
use crate::delay::DelayConfig;
use crate::envelope::Envelope;
use crate::error::RedisError;
use crate::hold::{Hold, Retry, due_after};
use crate::list::RedisListMessage;
#[cfg(feature = "testing")]
use crate::loopback::InFlight;
use crate::message::RedisMessage;
use crate::pubsub::RedisPubSubMessage;
use crate::stream::RequeueMode;

/// A settle a stream delivery owes: its `XACK`, and on a retry the copy or the schedule that
/// carries it forward.
#[derive(Debug)]
pub enum StreamOp {
    Ack(String),
    Republish(Vec<(String, Vec<u8>)>),
    Schedule {
        score: f64,
        member: Vec<u8>,
    },
    /// A retry that keeps the entry pending. It is a script with an answer of its own, so it
    /// goes beside the settles and into no segment.
    Hold(Retry),
}

/// The settle side of a [`RedisStream`](crate::RedisStream) subscription.
#[derive(Debug)]
pub struct StreamForm<Env> {
    key: Arc<str>,
    group: Arc<str>,
    delay: Option<DelayConfig>,
    requeue: RequeueMode,
    hold: Option<Arc<Hold>>,
    envelope: PhantomData<Env>,
}

impl<Env: Envelope> StreamForm<Env> {
    pub(crate) fn new(
        key: impl Into<Arc<str>>,
        group: impl Into<Arc<str>>,
        delay: Option<DelayConfig>,
        requeue: RequeueMode,
        hold: Option<Arc<Hold>>,
    ) -> Self {
        Self {
            key: key.into(),
            group: group.into(),
            delay,
            requeue,
            hold,
            envelope: PhantomData,
        }
    }

    /// Queues one settle into `sink`, a segment or the flush's settles.
    async fn queue<Sink>(&self, sink: &Sink, op: StreamOp) -> Result<(), Error>
    where
        Sink: StreamsInterface + SortedSetsInterface + KeysInterface + Sync,
    {
        self.queue_counted(sink, op).await.1
    }

    /// Queues one settle into `sink` and says how many of its commands reached it: a command
    /// refused after the first leaves the ones before it queued, and their replies still come
    /// back.
    async fn queue_counted<Sink>(&self, sink: &Sink, op: StreamOp) -> (usize, Result<(), Error>)
    where
        Sink: StreamsInterface + SortedSetsInterface + KeysInterface + Sync,
    {
        let one = |queued: Result<(), Error>| (usize::from(queued.is_ok()), queued);
        match op {
            // Taken out of the settles before they are queued.
            StreamOp::Hold(_) => (0, Ok(())),
            StreamOp::Ack(id) => one(sink.xack::<(), _, _, _>(&*self.key, &*self.group, id).await),
            StreamOp::Republish(fields) => one(sink
                .xadd::<(), _, _, _, _>(&*self.key, false, None::<()>, "*", fields)
                .await),
            StreamOp::Schedule { score, member } => {
                let cfg = self
                    .delay
                    .as_ref()
                    .expect("a schedule is owed only where a delay queue is named");
                let scheduled = sink
                    .zadd::<(), _, _>(cfg.zset_key(), None, None, false, false, (score, member))
                    .await;
                match (scheduled, cfg.ttl_millis()) {
                    (Err(err), _) => (0, Err(err)),
                    (Ok(()), None) => (1, Ok(())),
                    (Ok(()), Some(ttl)) => {
                        match sink.pexpire::<(), _>(cfg.zset_key(), ttl, None).await {
                            Ok(()) => (2, Ok(())),
                            Err(err) => (1, Err(err)),
                        }
                    }
                }
            }
        }
    }
}

impl<Env: Envelope> Form for StreamForm<Env> {
    type Message = RedisMessage<Env>;
    type Op = StreamOp;

    fn pool(msg: &RedisMessage<Env>) -> &Pool {
        msg.seeker().pool()
    }

    #[cfg(feature = "testing")]
    fn take_flight(msg: &mut RedisMessage<Env>) -> InFlight {
        msg.take_flight()
    }

    fn ack(&self, msg: RedisMessage<Env>, ops: &mut Vec<StreamOp>) -> Result<(), AckError> {
        let (id, _) = msg.into_settle();
        ops.push(StreamOp::Ack(id));
        Ok(())
    }

    fn nack(
        &self,
        msg: RedisMessage<Env>,
        requeue: bool,
        ops: &mut Vec<StreamOp>,
    ) -> Result<(), AckError> {
        // The claiming mode retries through the pending entries list: nothing is owed, and the
        // entry comes back on the subscription's own read.
        if requeue && let RequeueMode::LeavePending { .. } = self.requeue {
            drop(msg.into_settle());
            return Ok(());
        }
        if requeue && msg.seeker().hold().is_some() {
            ops.push(StreamOp::Hold(Self::retry(msg, None)));
            return Ok(());
        }
        // As on the direct path: a claimed entry an envelope without headers cannot copy stays
        // pending.
        if requeue && !Env::CARRIES_HEADERS && msg.redelivery_count().is_some() {
            drop(msg.into_settle());
            return Ok(());
        }
        let (id, body) = msg.into_settle();
        if requeue {
            let fields = body
                .envelope()
                .seal_entry(body.payload().to_vec(), body.headers(&self.key))
                .map_err(|err| AckError::Broker(Box::new(RedisError::seal(&self.key, err))))?;
            ops.push(StreamOp::Republish(fields));
        }
        ops.push(StreamOp::Ack(id));
        Ok(())
    }

    fn nack_after(
        &self,
        msg: RedisMessage<Env>,
        delay_by: Duration,
        ops: &mut Vec<StreamOp>,
    ) -> Result<(), AckError> {
        if msg.seeker().hold().is_some() {
            ops.push(StreamOp::Hold(Self::retry(msg, Some(due_after(delay_by)))));
            return Ok(());
        }
        let Some(cfg) = self.delay.as_ref() else {
            if let RequeueMode::LeavePending { .. } = self.requeue {
                drop(msg.into_settle());
                return Ok(());
            }
            return Err(AckError::Unsupported);
        };
        let (id, body) = msg.into_settle();
        // Scheduled before the `XACK` of the original, in the same order the direct path takes,
        // so a failure between the two leaves a duplicate rather than a loss.
        let (score, member) = cfg
            .scheduled(
                &id,
                body.payload(),
                body.headers(&self.key),
                delay_by,
                body.envelope(),
            )
            .map_err(|err| AckError::Broker(Box::new(RedisError::seal(&self.key, err))))?;
        ops.push(StreamOp::Schedule { score, member });
        ops.push(StreamOp::Ack(id));
        Ok(())
    }

    async fn close_atomic(&self, segment: &Segment, ops: &mut Vec<StreamOp>) -> Result<(), Error> {
        for op in ops.extract_if(.., |op| !matches!(op, StreamOp::Hold(_))) {
            match segment {
                Segment::Plain(pipeline) => self.queue(pipeline, op).await?,
                Segment::Atomic(pinned) => self.queue(pinned, op).await?,
            }
        }
        Ok(())
    }

    async fn send_ops(&self, client: &Client, ops: &mut Vec<StreamOp>) -> Sent {
        let mut sent = Sent::default();
        if ops.is_empty() {
            return sent;
        }
        let Some(hold) = &self.hold else {
            self.send_settles(client, ops, &mut sent).await;
            return sent;
        };
        let retries: Vec<Retry> = ops
            .extract_if(.., |op| matches!(op, StreamOp::Hold(_)))
            .filter_map(|op| match op {
                StreamOp::Hold(retry) => Some(retry),
                _ => None,
            })
            .collect();
        let settles = async {
            if !ops.is_empty() {
                self.send_settles(client, ops, &mut sent).await;
            }
        };
        // Boxed so that a flush of acknowledgements alone does not carry the renewal's future:
        // one allocation for a flush with a retry in it.
        let holds = async {
            if retries.is_empty() {
                (0, Ok(()))
            } else {
                Box::pin(hold.retry_all(retries)).await
            }
        };
        let ((), (commands, renewed)) = join(settles, holds).await;
        sent.commands += commands;
        if let Err(err) = renewed {
            sent.failed += 1;
            sent.first_error.get_or_insert(err);
        }
        sent
    }
}

impl<Env: Envelope> StreamForm<Env> {
    /// The retry that keeps `msg`'s entry pending, due at `due`.
    fn retry(msg: RedisMessage<Env>, due: Option<Instant>) -> Retry {
        let count = msg.redelivery_count().unwrap_or(0);
        let (id, _) = msg.into_settle();
        Retry { id, count, due }
    }

    async fn send_settles(&self, client: &Client, ops: &mut Vec<StreamOp>, sent: &mut Sent) {
        // An entry that retries is acknowledged only once the copy or the schedule carrying it
        // forward has succeeded, as on the direct path: the writes go out first, and a failed
        // one leaves its entry pending, a duplicate rather than a loss. A flush with no retry
        // sends its acknowledgements alone.
        let mut writes = Writes::default();
        let mut acked = Vec::new();
        for op in ops.drain(..) {
            match op {
                StreamOp::Ack(id) => {
                    if let Some(id) = writes.close(id) {
                        acked.push(id);
                    }
                }
                op => {
                    let (commands, queued) = self.queue_counted(writes.pipeline(client), op).await;
                    writes.queued(commands, queued, sent);
                }
            }
        }
        writes.send(&mut acked, sent).await;
        let settles = client.pipeline();
        if !acked.is_empty()
            && let Err(err) = settles
                .xack::<(), _, _, _>(&*self.key, &*self.group, acked)
                .await
        {
            sent.failed += 1;
            sent.first_error.get_or_insert(err);
        }
        sent.record(settles.try_all::<Value>().await);
    }
}

/// A settle a reliable list delivery owes: its `LREM` off the processing list and the end of its
/// tracking, and on a requeue the `LPUSH` back onto the queue before them.
#[derive(Debug)]
pub struct ListOp {
    value: Bytes,
    member: Option<Vec<u8>>,
    requeue: bool,
}

/// The settle side of a [`RedisList`](crate::RedisList) subscription.
#[derive(Debug)]
pub struct ListForm<Env> {
    main: Arc<str>,
    processing: Arc<str>,
    recovery_zset: Option<Arc<str>>,
    envelope: PhantomData<Env>,
}

impl<Env: Envelope> ListForm<Env> {
    pub(crate) fn new(
        main: impl Into<Arc<str>>,
        processing: impl Into<Arc<str>>,
        recovery_zset: Option<&str>,
    ) -> Self {
        Self {
            main: main.into(),
            processing: processing.into(),
            recovery_zset: recovery_zset.map(Arc::from),
            envelope: PhantomData,
        }
    }

    fn settle(
        msg: RedisListMessage<Env>,
        requeue: bool,
        ops: &mut Vec<ListOp>,
    ) -> Result<(), AckError> {
        let Some((value, member)) = msg.into_settle() else {
            return Err(AckError::Unsupported);
        };
        ops.push(ListOp {
            value,
            member,
            requeue,
        });
        Ok(())
    }

    async fn queue<Sink>(&self, sink: &Sink, op: ListOp) -> Result<(), Error>
    where
        Sink: ListInterface + SortedSetsInterface + Sync,
    {
        // Back onto the queue before it leaves the processing list, so a failure between the
        // two leaves a duplicate rather than a loss.
        if op.requeue {
            self.queue_requeue(sink, &op).await?;
        }
        self.queue_release(sink, op).await
    }

    /// The `LPUSH` that puts a requeued value back onto the queue.
    async fn queue_requeue<Sink>(&self, sink: &Sink, op: &ListOp) -> Result<(), Error>
    where
        Sink: ListInterface + Sync,
    {
        sink.lpush::<(), _, _>(&*self.main, op.value.clone()).await
    }

    /// The `LREM` off the processing list, and the end of the value's tracking.
    async fn queue_release<Sink>(&self, sink: &Sink, op: ListOp) -> Result<(), Error>
    where
        Sink: ListInterface + SortedSetsInterface + Sync,
    {
        sink.lrem::<(), _, _>(&*self.processing, 1, op.value)
            .await?;
        if let (Some(zset), Some(member)) = (&self.recovery_zset, op.member) {
            sink.zrem::<(), _, _>(&**zset, member).await?;
        }
        Ok(())
    }
}

impl<Env: Envelope> Form for ListForm<Env> {
    type Message = RedisListMessage<Env>;
    type Op = ListOp;

    fn pool(msg: &RedisListMessage<Env>) -> &Pool {
        msg.pool()
    }

    #[cfg(feature = "testing")]
    fn take_flight(msg: &mut RedisListMessage<Env>) -> InFlight {
        msg.take_flight()
    }

    fn ack(&self, msg: RedisListMessage<Env>, ops: &mut Vec<ListOp>) -> Result<(), AckError> {
        Self::settle(msg, false, ops)
    }

    fn nack(
        &self,
        msg: RedisListMessage<Env>,
        requeue: bool,
        ops: &mut Vec<ListOp>,
    ) -> Result<(), AckError> {
        Self::settle(msg, requeue, ops)
    }

    fn nack_after(
        &self,
        msg: RedisListMessage<Env>,
        _delay: Duration,
        _ops: &mut Vec<ListOp>,
    ) -> Result<(), AckError> {
        // A list has no delay of its own: the runtime drops the entry and publishes the copy.
        drop(msg);
        Err(AckError::Unsupported)
    }

    async fn close_atomic(&self, segment: &Segment, ops: &mut Vec<ListOp>) -> Result<(), Error> {
        for op in ops.drain(..) {
            match segment {
                Segment::Plain(pipeline) => self.queue(pipeline, op).await?,
                Segment::Atomic(pinned) => self.queue(pinned, op).await?,
            }
        }
        Ok(())
    }

    async fn send_ops(&self, client: &Client, ops: &mut Vec<ListOp>) -> Sent {
        let mut sent = Sent::default();
        if ops.is_empty() {
            return sent;
        }
        // A requeued value leaves the processing list only once its `LPUSH` has succeeded, as
        // on the direct path: a failed one leaves it where recovery finds it, a duplicate rather
        // than a loss. A flush with no requeue sends its releases alone.
        let mut writes = Writes::default();
        let mut released = Vec::new();
        for op in ops.drain(..) {
            if op.requeue {
                let queued = self.queue_requeue(writes.pipeline(client), &op).await;
                writes.queued(usize::from(queued.is_ok()), queued, &mut sent);
            }
            if let Some(op) = writes.close(op) {
                released.push(op);
            }
        }
        writes.send(&mut released, &mut sent).await;
        let settles = client.pipeline();
        for op in released {
            if let Err(err) = self.queue_release(&settles, op).await {
                sent.failed += 1;
                sent.first_error.get_or_insert(err);
            }
        }
        sent.record(settles.try_all::<Value>().await);
        sent
    }
}

/// The writes that carry retried deliveries forward within one flush, sent before the
/// settlements that release those deliveries, and which of the deliveries they cleared.
struct Writes<Settle> {
    pipeline: Option<Pipeline<Client>>,
    /// The delivery being assembled: commands queued, whether it wrote, whether one was refused.
    commands: usize,
    wrote: bool,
    refused: bool,
    /// Per delivery with writes, in order: how many commands it queued, whether one was
    /// refused, and the settlement it owes once they succeed.
    owed: Vec<(usize, bool, Settle)>,
}

impl<Settle> Default for Writes<Settle> {
    fn default() -> Self {
        Self {
            pipeline: None,
            commands: 0,
            wrote: false,
            refused: false,
            owed: Vec::new(),
        }
    }
}

impl<Settle> Writes<Settle> {
    /// The pipeline the writes go into, opened on the first one.
    fn pipeline(&mut self, client: &Client) -> &Pipeline<Client> {
        self.pipeline.get_or_insert_with(|| client.pipeline())
    }

    /// Accounts for `commands` queued for the delivery being assembled, and for the refusal of
    /// the rest of its writes when `queued` is one: the commands queued before a refusal still
    /// answer, so they count toward the replies all the same.
    fn queued(&mut self, commands: usize, queued: Result<(), Error>, sent: &mut Sent) {
        self.wrote = true;
        self.commands += commands;
        match queued {
            Ok(()) => {}
            Err(err) => {
                self.refused = true;
                sent.failed += 1;
                sent.first_error.get_or_insert(err);
            }
        }
    }

    /// Closes the delivery being assembled: its settlement is due now when it wrote nothing,
    /// and waits for its writes otherwise.
    fn close(&mut self, settle: Settle) -> Option<Settle> {
        if !std::mem::take(&mut self.wrote) {
            return Some(settle);
        }
        let commands = std::mem::take(&mut self.commands);
        let refused = std::mem::take(&mut self.refused);
        self.owed.push((commands, refused, settle));
        None
    }

    /// Sends the writes and moves into `due` the settlements whose writes all succeeded.
    async fn send(self, due: &mut Vec<Settle>, sent: &mut Sent) {
        let Some(pipeline) = self.pipeline else {
            return;
        };
        let results = pipeline.try_all::<Value>().await;
        let expected: usize = self.owed.iter().map(|(commands, _, _)| commands).sum();
        if results.len() != expected {
            // The answers cannot be matched to their deliveries: no write is taken as done.
            sent.record(results);
            return;
        }
        sent.commands += results.len();
        let mut results = results.into_iter();
        for (commands, refused, settle) in self.owed {
            let mut done = !refused;
            for result in results.by_ref().take(commands) {
                if let Err(err) = result {
                    done = false;
                    sent.failed += 1;
                    sent.first_error.get_or_insert(err);
                }
            }
            if done {
                due.push(settle);
            }
        }
    }
}

/// The settle side of a [`RedisPubSub`](crate::RedisPubSub) subscription, which settles nothing:
/// its window carries the handlers' commands alone.
#[derive(Debug)]
pub struct PubSubForm<Env>(PhantomData<Env>);

impl<Env> Default for PubSubForm<Env> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<Env: Envelope> Form for PubSubForm<Env> {
    type Message = RedisPubSubMessage<Env>;
    type Op = std::convert::Infallible;

    fn pool(msg: &RedisPubSubMessage<Env>) -> &Pool {
        msg.pool()
    }

    #[cfg(feature = "testing")]
    fn take_flight(msg: &mut RedisPubSubMessage<Env>) -> InFlight {
        msg.take_flight()
    }

    fn ack(&self, _msg: RedisPubSubMessage<Env>, _ops: &mut Vec<Self::Op>) -> Result<(), AckError> {
        Err(AckError::Unsupported)
    }

    fn nack(
        &self,
        _msg: RedisPubSubMessage<Env>,
        _requeue: bool,
        _ops: &mut Vec<Self::Op>,
    ) -> Result<(), AckError> {
        Err(AckError::Unsupported)
    }

    fn nack_after(
        &self,
        _msg: RedisPubSubMessage<Env>,
        _delay: Duration,
        _ops: &mut Vec<Self::Op>,
    ) -> Result<(), AckError> {
        Err(AckError::Unsupported)
    }

    fn close_atomic(
        &self,
        _segment: &Segment,
        _ops: &mut Vec<Self::Op>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        ready(Ok(()))
    }

    fn send_ops(
        &self,
        _client: &Client,
        _ops: &mut Vec<Self::Op>,
    ) -> impl Future<Output = Sent> + Send {
        ready(Sent::default())
    }
}
