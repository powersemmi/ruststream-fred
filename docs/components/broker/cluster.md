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
- A [sharded Pub/Sub](../pubsub/pubsub-mode.md) subscription stops receiving when its channel's slot moves; restart the service after a resharding.

A pool the service builds itself needs [one setting of its own](./from-pool.md#on-a-cluster).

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
