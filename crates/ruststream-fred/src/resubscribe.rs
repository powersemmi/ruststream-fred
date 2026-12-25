//! Keeping a Pub/Sub subscription subscribed.
//!
//! The server forgets a connection's subscriptions when the connection drops, and `fred` reconnects
//! the socket without repeating them. A cluster also takes a subscription away from a connection
//! that stays up: a sharded one when its slot moves or its node stops being the primary, and `fred`
//! drops the push that says so. Messages published until the subscription is back reach nobody,
//! which is what Pub/Sub promises. A task per subscription brings it back, and costs nothing per
//! message.

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use fred::clients::Client;
use fred::error::Error;
use fred::interfaces::{ClientLike, ClusterInterface, EventInterface, PubsubInterface};
use fred::types::config::Server;
use fred::types::{ClusterHash, ClusterStateChange, CustomCommand, Value};
use fred::util::redis_keyslot;
use futures::future::select;
use tokio::runtime::Handle;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tracing::{info, warn};

use crate::connection::Connection;
use crate::read_pause::{FIRST_WAIT, LONGEST_WAIT};
use crate::redirect;

/// How often a cluster's sharded subscription is asked about, since nothing tells the client that
/// the server took it away. It is the longest the gap after a moved slot or a failover lasts, at
/// two small commands per subscription at most.
const CHECK_EVERY: Duration = Duration::from_secs(5);

/// How long a command that brings a subscription back may take before it is tried again. A node
/// that stopped answering would otherwise hold the subscription for as long as it stays so.
const COMMAND_LIMIT: Duration = Duration::from_secs(5);

/// How long reading the cluster's map again may take, the client's own limits on a node that hangs
/// included.
const SYNC_LIMIT: Duration = Duration::from_secs(60);

/// What a Pub/Sub subscription's client subscribes to, kept so it can subscribe again.
pub(crate) enum Resubscribe {
    Channel(String),
    ShardedChannel(String),
    Pattern(String),
}

impl Resubscribe {
    fn name(&self) -> &str {
        match self {
            Self::Channel(name) | Self::ShardedChannel(name) | Self::Pattern(name) => name,
        }
    }
}

/// What a client says before its first subscribe that the task listens to. Taken by then, so that
/// nothing that happens in between is missed.
pub(crate) struct Events {
    reconnects: Receiver<Server>,
    changes: Receiver<Vec<ClusterStateChange>>,
}

impl Events {
    pub(crate) fn of(client: &Client) -> Self {
        Self {
            reconnects: client.reconnect_rx(),
            changes: client.cluster_change_rx(),
        }
    }
}

/// The dedicated client of a Pub/Sub subscription, and the task that keeps it subscribed.
pub(crate) struct Resubscribing {
    pub(crate) client: Client,
    pub(crate) task: JoinHandle<()>,
}

impl Resubscribing {
    /// Starts the task on `runtime`, once `client` has subscribed to `target`. `cluster` is the
    /// broker's connection when it is a cluster, whose shutdown ends the task.
    pub(crate) fn new(
        client: Client,
        events: Events,
        target: Resubscribe,
        cluster: Option<Arc<Connection>>,
        runtime: &Handle,
    ) -> Self {
        let subscriber = client.clone();
        let task = match cluster {
            None => runtime.spawn(after_reconnects(subscriber, events.reconnects, target)),
            Some(connection) => {
                let mut held = Held {
                    node: None,
                    client: subscriber,
                    target,
                };
                held.node = held.route();
                runtime.spawn(held.follow(events, connection))
            }
        };
        Self { client, task }
    }
}

/// A single server or a sentinel's primary: the one thing that takes a subscription away is its
/// connection dropping, so the subscribe is repeated after each reconnect.
async fn after_reconnects(client: Client, mut reconnects: Receiver<Server>, target: Resubscribe) {
    loop {
        match reconnects.recv().await {
            Ok(_) | Err(RecvError::Lagged(_)) => {}
            Err(RecvError::Closed) => return,
        }
        let outcome = match &target {
            Resubscribe::Channel(name) => client.subscribe(name).await,
            Resubscribe::ShardedChannel(name) => redirect::once(|| client.ssubscribe(name)).await,
            Resubscribe::Pattern(name) => client.psubscribe(name).await,
        };
        if let Err(error) = outcome {
            warn!(
                subscription = target.name(),
                %error,
                "a Redis Pub/Sub subscription reconnected but could not subscribe again; \
                 it receives nothing until its connection drops and reconnects"
            );
        }
    }
}

/// Why a cluster's subscription is looked at.
enum Cause {
    /// A connection to this node was opened again; `None` when which was missed.
    Reconnected(Option<Server>),
    /// The client's map of the cluster changed.
    Changed,
    /// The period of the sharded check ran out.
    Due,
}

/// A cluster's subscription and the node it may be held on.
struct Held {
    client: Client,
    target: Resubscribe,
    /// Where the last subscribe was sent. Set before the send: one that ran out of
    /// [`COMMAND_LIMIT`] may still arrive, and only what is remembered here is asked again or
    /// unsubscribed, rather than subscribed a second time elsewhere.
    node: Option<Server>,
}

impl Held {
    /// The node `fred` sends this subscribe to by the map it has now: the owner of the channel's
    /// slot for a sharded one, and of the slot of the client's id for the others.
    fn route(&self) -> Option<Server> {
        let key = match &self.target {
            Resubscribe::ShardedChannel(name) => name.as_str(),
            Resubscribe::Channel(_) | Resubscribe::Pattern(_) => self.client.id(),
        };
        let map = self.client.cached_cluster_state()?;
        map.get_server(redis_keyslot(key.as_bytes())).cloned()
    }

    /// The node it may be held on, while the client still has a connection to it: one to every
    /// primary of its map. A command sent to any other node would reconnect the whole client.
    fn connected_node(&self) -> Option<Server> {
        let map = self.client.cached_cluster_state()?;
        let node = self.node.clone()?;
        map.unique_primary_nodes().contains(&node).then_some(node)
    }

    async fn follow(mut self, mut events: Events, connection: Arc<Connection>) {
        let period = match self.target {
            Resubscribe::ShardedChannel(_) => CHECK_EVERY,
            // Nothing takes the others away while their node stays: only an event is waited for.
            Resubscribe::Channel(_) | Resubscribe::Pattern(_) => Duration::from_hours(24),
        };
        loop {
            let cause = tokio::select! {
                reconnected = events.reconnects.recv() => match reconnected {
                    Ok(node) => Cause::Reconnected(Some(node)),
                    Err(RecvError::Lagged(_)) => Cause::Reconnected(None),
                    Err(RecvError::Closed) => return,
                },
                changed = events.changes.recv() => match changed {
                    Ok(_) | Err(RecvError::Lagged(_)) => Cause::Changed,
                    Err(RecvError::Closed) => return,
                },
                () = connection.sleep_until_or_closed(Instant::now() + period) => Cause::Due,
            };
            if connection.is_closed() || !self.bring_back(&cause, &connection).await {
                return;
            }
        }
    }

    /// Subscribes as `cause` asks, again and again until it works. `false` once the broker shut
    /// down.
    async fn bring_back(&mut self, cause: &Cause, connection: &Connection) -> bool {
        let mut lost = false;
        let mut failing = false;
        let mut wait = FIRST_WAIT;
        loop {
            let error = match timeout(COMMAND_LIMIT, self.repeat(cause, &mut lost)).await {
                Ok(Ok(())) => break,
                Ok(Err(error)) => error.to_string(),
                Err(elapsed) => {
                    // A node that hangs, or whose host is gone, closes no connection and redirects
                    // nobody, so only asking the others shows that one of them took its place.
                    // Waited out: the client may ask the hanging node first, and one it gave up on
                    // would still run, before the next.
                    //
                    // Without a reconnection policy one failed read of the map ends the client for
                    // good, so such a client waits for the node instead.
                    if self.client.client_reconnect_policy().is_some() {
                        let closed =
                            pin!(connection.sleep_until_or_closed(Instant::now() + SYNC_LIMIT));
                        select(pin!(self.client.sync_cluster()), closed).await;
                    }
                    elapsed.to_string()
                }
            };
            if !failing {
                failing = true;
                warn!(
                    subscription = self.target.name(),
                    %error,
                    "a Redis Pub/Sub subscription could not subscribe again and is trying until \
                     it does; it may receive nothing until then"
                );
            }
            connection
                .sleep_until_or_closed(Instant::now() + wait)
                .await;
            if connection.is_closed() {
                return false;
            }
            wait = LONGEST_WAIT.min(wait * 2);
        }
        if failing {
            info!(
                subscription = self.target.name(),
                "a Redis Pub/Sub subscription subscribes again"
            );
        }
        if lost {
            warn!(
                subscription = self.target.name(),
                "a Redis Pub/Sub subscription was taken away and is back; messages published in \
                 between are lost"
            );
        }
        true
    }

    /// One attempt. Sets `lost` when the subscription turns out to have been gone.
    async fn repeat(&mut self, cause: &Cause, lost: &mut bool) -> Result<(), Error> {
        match &self.target {
            Resubscribe::ShardedChannel(name) => {
                let name = name.clone();
                // Set when the node would not say whether it still holds the subscription.
                let mut unsure = false;
                if let Some(node) = self.connected_node() {
                    if self.route().as_ref() == Some(&node) {
                        match self.holds(&node).await {
                            Some(true) => return Ok(()),
                            Some(false) => *lost = true,
                            None => unsure = true,
                        }
                    } else {
                        // The slot has another owner: what is left on the old node goes first, so
                        // that no message arrives twice. A node that refuses has nothing left.
                        let old = self.client.with_cluster_node(node);
                        let _ = old.sunsubscribe(name.clone()).await;
                        *lost = true;
                    }
                } else {
                    *lost = true;
                }
                self.node = self.route();
                let mut sent = self.client.ssubscribe(name.clone()).await;
                if sent.as_ref().is_err_and(redirect::refused) {
                    // The node it was on no longer serves the slot, so it had lost the
                    // subscription.
                    *lost |= unsure;
                    self.node = self.route();
                    sent = self.client.ssubscribe(name).await;
                }
                sent?;
            }
            Resubscribe::Channel(name) | Resubscribe::Pattern(name) => {
                if matches!(cause, Cause::Due) {
                    return Ok(());
                }
                let name = name.clone();
                let pattern = matches!(self.target, Resubscribe::Pattern(_));
                if let Some(node) = self.connected_node() {
                    // On the node that holds it, where the repeat makes no second subscription.
                    if matches!(cause, Cause::Reconnected(at) if at.as_ref().is_none_or(|at| *at == node))
                    {
                        *lost = true;
                    }
                    let holder = self.client.with_cluster_node(node);
                    if pattern {
                        holder.psubscribe(name).await?;
                    } else {
                        holder.subscribe(name).await?;
                    }
                } else {
                    // The client dropped its connection to the node, and the subscription with it.
                    *lost = true;
                    self.node = self.route();
                    if pattern {
                        self.client.psubscribe(name).await?;
                    } else {
                        self.client.subscribe(name).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether the connection to `node` still holds the sharded subscription, `None` when the
    /// server does not say.
    ///
    /// The connection is this subscription's alone, so what `CLIENT INFO` counts on it is it. The
    /// answer only spares a subscribe, so no failure to get one stops the subscribe: the server may
    /// refuse the command (to a user without the right, or to a subscribed connection of the older
    /// protocol), and a broken connection fails the subscribe as well.
    async fn holds(&self, node: &Server) -> Option<bool> {
        let command = CustomCommand::new_static("CLIENT", ClusterHash::Random, false);
        let asked: Result<Value, Error> = self
            .client
            .with_cluster_node(node.clone())
            .custom(command, vec!["INFO"])
            .await;
        counts_sharded(asked.ok()?.as_str()?.as_ref())
    }
}

/// Whether a `CLIENT INFO` line counts a sharded subscription, `None` when it has no such count:
/// Redis reports it since 7.0.3.
fn counts_sharded(info: &str) -> Option<bool> {
    let count = info
        .split(' ')
        .find_map(|field| field.strip_prefix("ssub="))?;
    Some(count != "0")
}

#[cfg(test)]
mod tests {
    use super::counts_sharded;

    #[test]
    fn a_server_that_does_not_count_sharded_subscriptions_has_not_lost_one() {
        assert_eq!(
            counts_sharded("id=3 sub=0 psub=0 ssub=1 multi=-1"),
            Some(true)
        );
        assert_eq!(
            counts_sharded("id=3 sub=0 psub=0 ssub=0 multi=-1"),
            Some(false)
        );
        assert_eq!(counts_sharded("id=3 sub=0 psub=0 multi=-1"), None);
    }
}

#[cfg(all(test, feature = "testing"))]
mod in_process {
    use std::time::Duration;

    use ruststream::testing::InProcess;
    use tokio::time::sleep;

    use crate::broker::RedisBroker;
    use crate::captured_log::Log;
    use crate::pubsub::{PubSubMode, RedisPubSub};

    /// The in-process cluster moves nothing, so no subscription on it is ever reported lost.
    #[tokio::test(start_paused = true)]
    async fn an_idle_sharded_subscription_is_not_reported_lost() {
        let log = Log::default();
        let _logging = log.capture();
        let broker = RedisBroker::cluster(["127.0.0.1:7000"])
            .connect_in_process()
            .await
            .expect("connect");
        let def = RedisPubSub::new("events").mode(PubSubMode::Sharded);
        let _subscriber = broker.subscribe_pubsub(def).await.expect("subscribe");
        // Several periods of the check a real cluster gets.
        sleep(Duration::from_mins(1)).await;
        assert!(log.lines().is_empty(), "{:?}", log.lines());
    }
}
