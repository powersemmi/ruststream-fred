---
sidebar_position: 5
title: Flush
description: "A window flushes when the read's COUNT has settled, when nothing is outstanding, or when the subscription stops."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Flush

A window flushes when the read's `COUNT` has settled, when nothing is outstanding, or when the subscription stops.

The flush sends the segments of the acknowledged deliveries, then one pipeline of settles, on a connection of the pool apart from the one the reads block on.
A stream's settles leave as one `XACK`, a [reliable list](../lists/reliable.md)'s as one `LREM` per entry.
Under load that is one round trip per fetched batch; on a trickle the window leaves as soon as the last handler of the read returns.
What a handler queued follows its delivery's outcome:

| Outcome | The handler's commands | The settle |
| --- | --- | --- |
| `ack` | sent, before the settle | the form's own: `XACK`, `LREM` |
| `drop` | dropped | sent alone |
| `retry`, [`retry_after`](../acknowledgement/retry-after.md) | dropped | the retry's: the copy or the `ZADD`, then `XACK`; on `claiming` and `reclaim`, what [holds the entry](../acknowledgement/retry-after.md#a-held-entry) |
| unsettled | dropped | none: the entry stays pending |

[Pub/Sub](../pubsub/index.md) and a [simple list](../lists/index.md) settle nothing, so on them every outcome but `ack` drops the segment.
A flush that fails is reported once on the delivery stream, with the subscription, the number of commands and settles it carried, and how many of them failed.
On the forms that settle, an entry whose settle failed stays pending in the group, or on the processing list.
A [`claiming`](../streams/claiming.md) or [`reclaim`](../streams/reclaim.md) subscription and a list [recovery set](../lists/recovery.md) deliver it again.

The settles leave in a pipeline of their own, so a command of a segment that the server refuses does not hold back its delivery's settle.
That input is acknowledged and the refused command, a publish for one, is lost; [`RedisError::Flush`](../broker/errors.md) on the subscription reports it.
Mount the handler with [`.atomic()`](./atomic.md) when a publish must not be lost this way: on a [cluster](../broker/cluster.md#while-slots-move) that is moving the slot, nothing of the delivery's block runs and the input stays pending.
The [Window](../../architecture/window.md) page draws the flush and the [Settlement](../../architecture/settlement.md) page what each outcome becomes per form.

A [batch](../subscriptions/batches.md) mount's segment is the whole batch.
The body's commands and the settles of every entry leave together, and the commands only if every entry is acknowledged.
A pipelined reliable list reads its batch with one pipeline of `LMOVE`, a simple one with `RPOP key count`.
On a [cluster](../broker/cluster.md#while-slots-move) the `LMOVE` commands are one `MULTI` / `EXEC`, so a slot that moves meanwhile refuses all of them or none.
An ACL user of such a subscription needs `MULTI` and `EXEC`.
On an empty queue both wait with their blocking pop, `BLMOVE` or `BRPOP`, for the next entry.

## Example

A batch handler records every order of the batch; one order without items drops the batch, and every push it queued.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_pipelining_flush.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_pipelining_flush.rs#batch"
```

</TabItem>
</Tabs>
