---
title: Acknowledgement
description: "What ack and nack do on each form: XACK on a stream, LREM on a reliable list, nothing on a simple list or a channel."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Acknowledgement

What ack and nack do on each form: `XACK` on a stream, `LREM` on a reliable list, nothing on a simple list or a channel.

A handler ends a delivery with an outcome: [`ack`](api:ruststream::runtime::HandlerOutcome::ack), [`retry`](api:ruststream::runtime::HandlerOutcome::retry) or [`drop`](api:ruststream::runtime::HandlerOutcome::drop).
The runtime settles the delivery with that outcome, and each form turns it into its own Redis commands.

| Form | ack | retry | drop |
| --- | --- | --- | --- |
| Stream, `new` | `XACK` | `XADD` of a copy, then `XACK` | `XACK` |
| Stream, `claiming` | `XACK` | the entry stays pending and comes back after `min_idle` | `XACK` |
| Stream, `reclaim` | `XACK` | the entry stays pending and comes back at once | `XACK` |
| List, reliable | `LREM` off the processing list | `LPUSH` back onto the queue, then `LREM` | `LREM` |
| List, simple | nothing | nothing | nothing |
| Channel or pattern | nothing | nothing | nothing |

On a `new` stream subscription a retry appends a copy and then acknowledges the original, so a crash between the two leaves a duplicate rather than a loss.
The copy is a new entry with a new id.
A `claiming` or `reclaim` subscription keeps the entry in the pending entries list instead: nothing is appended, and the entry keeps its id and its [delivery count](./counts.md).
A simple list and Pub/Sub keep nothing to settle: the entry left Redis when it was popped, and a message is gone once it is pushed.
An ack, a drop or a retry there reports [`AckError::Unsupported`](api:ruststream::AckError::Unsupported), and the runtime logs an `ack / nack failed` warning for each delivery.
A retry there delivers nothing again, unless it is a [`retry_after`](./retry-after.md) or a [cap](./dead-letter.md) is declared: both travel as a copy the runtime publishes.

## Retries by subscription

Each subscription keeps a retried message somewhere, and that decides what a cap counts and what a crash costs.
The choice of subscription is the service's.

| Subscription | `retry` without a cap | `retry_after` | A cap counts | A crash during a delay |
| --- | --- | --- | --- | --- |
| Stream, `new` | a copy at once | a copy the process holds | the retry-count header of the copies | loses the copy |
| Stream, `new` with [`delayed_retry`](./delayed-retry.md) | a copy at once | a copy in a sorted set | the retry-count header of the copies | keeps the copy, outside the sweep itself |
| Stream, `claiming` | the entry, after `min_idle` | the entry, [held](./retry-after.md#a-held-entry) for the delay | Redis's delivery count | brings the entry back after `min_idle` |
| Stream, `reclaim` | the entry, at once | the entry, [held](./retry-after.md#a-held-entry) for the delay | Redis's delivery count | brings the entry back after `min_idle` |
| List, reliable | a copy back onto the queue | a copy the process holds | the retry-count header of the copies | loses the copy |
| List, simple, and Pub/Sub | nothing | a copy the process holds | the retry-count header of the copies | loses the copy |

## Example

A payment is charged, dropped when it is malformed, or retried when the gateway is busy.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_acknowledgement.rs#outcomes"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_acknowledgement.rs#outcomes"
```

</TabItem>
</Tabs>
