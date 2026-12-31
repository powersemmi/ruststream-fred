---
sidebar_position: 1
title: retry_after
description: "retry_after holds a claiming or reclaiming entry pending for the delay; elsewhere the runtime republishes a copy, which a crash before the timer loses."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# retry_after

[`retry_after(delay)`](api:ruststream::runtime::HandlerOutcome::retry_after) holds a claiming or reclaiming entry pending for the delay; elsewhere the runtime republishes a copy, which a crash before the timer loses.

Redis has no per-message delay.
On a [`new`](../streams/index.md) stream subscription, a list and Pub/Sub the runtime serves it.
It settles the delivery, holds the payload and headers in memory, and publishes a copy once the delay is up.
The copy goes where the subscription's descriptor says a copy goes: the stream key, the list key or the channel, and for a pattern the channel its registration names.
It carries [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) one higher than the delivery it replaces.
The copy waits in the service's memory, so it is at most once over the delay: a process that exits before the timer fires loses it.
A simple list and Pub/Sub settle nothing, and they get the copy all the same.
The copy leaves through the registration's retry publisher, which [`out_retry`](./out-retry.md) replaces.
A `new` stream subscription that has to keep the delayed message across a crash parks it in Redis with [`DelayedRetry`](./delayed-retry.md).

## A held entry

A [`claiming`](../streams/claiming.md) or [`reclaim`](../streams/reclaim.md) subscription makes no copy.
The entry stays in the group's pending list and comes back when the delay has passed, shorter or longer than `min_idle`.
Its id and Redis's [delivery count](./counts.md) stay, so a [cap](./dead-letter.md) counts every attempt and needs no header.
The service renews the idle time of a held entry until the delay is up.
For a delay longer than `min_idle` it asks Redis who has the entry and extends it every third of `min_idle`, two round trips for up to 500 entries.
It keeps an id, a count and a due time per entry, not the payload.
An instance that stalled and woke up leaves alone an entry another instance has claimed in the meantime.
The exception is a command held up on its way: an entry can be taken back from another instance only when the hold-up is longer than `min_idle`.
After the group was moved back, a hold-up longer than the entry had been idle is enough.
[`verify_owner`](./verify-owner.md) removes this limit.
Give every consumer of the group the same `min_idle`: one with a smaller value claims an entry that another still holds.
A program of your own that claims the entry with `JUSTID` under the same consumer name goes unnoticed, and the renewals carry on.

A delay lasts as long as the service that holds it.
After a crash or a shutdown, which does not wait for the delays, the entry comes back once it has been idle `min_idle`, as one more delivery.

Holding needs the rights to run `XPENDING` and `XCLAIM` on the stream.
A subscription whose user lacks one logs a warning and retries without a hold: on `claiming` the delay rounds up to `min_idle`, and on `reclaim` a retry is a copy that starts the delivery count over.
Through an [envelope without headers](../subscriptions/envelopes/without-headers.md) no copy is made: the entry stays pending and comes back after `min_idle`.
A `claiming` subscription also wakes its blocked read with `CLIENT UNBLOCK`; without that right a retry may be late by up to one [`block`](../subscriptions/block.md).

## Example

A card payment the gateway timed out on is charged again 30 seconds later.
The mount gives it five tries under a [cap](./dead-letter.md) and then moves it to `card-payments.failed`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_acknowledgement_retries.rs#retry_after"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_acknowledgement_retries.rs#retry_after"
```

</TabItem>
</Tabs>
