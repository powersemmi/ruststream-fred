---
sidebar_position: 1
title: Cluster
description: "RedisBroker::cluster takes seed nodes, of which one reachable node is enough; the client discovers the rest of the cluster."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Cluster

[`RedisBroker::cluster`](api:ruststream_fred::RedisBroker::cluster) takes seed nodes, of which one reachable node is enough; the client discovers the rest of the cluster.

Each seed is a `host:port` address, and a seed without a port means `6379`.
At startup the client reads the slot map from the first seed that answers.
From then on it sends each command to the node that owns its key's hash slot.
A cluster seed list carries no password, so a cluster that requires one takes [`credentials`](./authentication.md).

Redis refuses a command or a transaction whose keys live in different hash slots.
So the [transactional](../transactions/index.md) policy `TransactionalPublish` refuses a cluster, and a service that names it does not start.
A [reliable list](../lists/reliable.md) moves an entry between its queue and its processing list in one command, so both keys need one slot.
A hash tag gives them one: in `{jobs}` and `{jobs}.processing` only `jobs` is hashed.
A reliable list whose two keys hash apart refuses to start, and the error names the hash tag that fixes it.
In `#[outgoing(name = "..")]` braces mark a name template, so a type published to a tagged key declares no name, and the call site names the key.

## While slots move

A resharding moves hash slots between primaries while the service runs.
Retry a failed publish from the handler, for example with [`retry_after`](../acknowledgement/retry-after.md), and make the handler safe to run twice for one entry.
Other slots go on as before.

- A publish to a moving slot can fail with an error.
  Right after a move, a stream publish can fail once more on each connection of the [pool](./pool.md).
- The crate repeats once, by itself, a list or channel publish, an acknowledgement, a retry and a read that met a finished move.
  The flush of a [`.pipeline()`](../pipelining/flush.md) window is not repeated: it fails, and the subscription reports it.
- A read of a moving slot waits with a growing pause, up to 5 seconds, and goes on once the slot has moved.
  The log says `reads are failing` and then `reads work again`, with the subscription's name.
- An acknowledgement can be refused while the slot is on its way, and the entry stays where it was.
  A [`claiming`](../streams/claiming.md) or [`reclaim`](../streams/reclaim.md) subscription and a list [recovery set](../lists/recovery.md) deliver it again, so the handler sees it twice.
  Without one of them it stays pending in the group, or on the processing list.
- The renewals of [held entries](../acknowledgement/retry-after.md#a-held-entry) are refused while their slot is on its way.
  An entry that a `claiming` or `reclaim` subscription holds for a delay can come back early, once it has been idle `min_idle`.
  Nothing is lost, and its delivery count is right.
- A [sharded Pub/Sub](../pubsub/pubsub-mode.md) subscription follows its channel's slot, as [below](#pubsub-when-nodes-change).

A pool the service builds itself needs [one setting of its own](./from-pool.md#on-a-cluster).

## Pub/Sub when nodes change

A Pub/Sub subscription is brought back by itself when the cluster takes it away.
Messages published in the gap are lost, and none arrives twice.

- A [sharded](../pubsub/pubsub-mode.md) subscription is checked every 5 seconds on its own connection.
  `CLIENT INFO` asks whether the server still holds it.
  When the server does not answer the question, the subscription subscribes once more, which changes nothing while it is held.
  A connection on RESP2, the default, is not answered while it is subscribed, so a check costs two commands.
  After its slot moved or its shard failed over, it subscribes again, so the gap lasts up to about 5 seconds.
- A node that hangs, or whose host is gone, closes no connection.
  A sharded check that gets no answer for 5 seconds asks the configured nodes who took its place, up to 10 seconds for each that does not answer either.
  Give the broker more than one node, so that one of them can answer.
  On a [pool of the service's own](./from-pool.md) without a reconnection policy it asks nobody and waits until the node answers again.
- A classic or [pattern](../pubsub/pattern.md) subscription hangs on one node and receives what every node publishes.
  It subscribes again after a dropped connection, and on another node once its own has left the cluster.
- A node that the cluster forgot and that keeps running leaves the subscriptions held on it silent until it stops.
  That covers a sharded one too: a node drained of its slots becomes a replica and goes on serving it.
- A subscribe that fails is tried again with a growing pause, up to 5 seconds, until it works.

An ACL user of such a service needs the subscribe and unsubscribe commands of its subscriptions.
`CLIENT INFO` (`+client|info`) is optional.
A user without it keeps its subscriptions, and the server records each refused `CLIENT INFO` in `ACL LOG`.
The warning about a gap is then missing for a sharded subscription that was taken away and came back without a redirect.

The log names the subscription: `was taken away and is back` after a gap, `could not subscribe again` and then `subscribes again` around failing attempts.

## Testing

A [`TestApp`](../testing/index.md) test runs a cluster service in process.
The in-process Redis keeps the cluster topology and refuses what spans hash slots, as a cluster does.

## Example

The service works a reliable list under the hash tag `{jobs}` and reaches the cluster through two seeds.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_broker_cluster.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_broker_cluster.rs#app"
```

</TabItem>
</Tabs>
