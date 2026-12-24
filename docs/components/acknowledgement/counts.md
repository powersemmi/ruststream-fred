---
sidebar_position: 4
title: Counts
description: "The claiming modes report Redis's delivery count and idle time as headers, and a cap counts with it."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Counts

The claiming modes report Redis's delivery count and idle time as headers, and a cap counts with it.

A consumer group counts how often it has handed out each pending entry.
The two stream modes that claim entries, [`claiming`](api:ruststream_fred::stream::RedisStream::claiming) and [`reclaim`](api:ruststream_fred::stream::RedisStream::reclaim), put that count on every delivery in [`DELIVERY_COUNT_HEADER`](api:ruststream_fred::DELIVERY_COUNT_HEADER).
[`IDLE_MS_HEADER`](api:ruststream_fred::IDLE_MS_HEADER) carries how long the entry had been pending, in milliseconds.
A `claiming` delivery reports the attempts made before it, so a fresh entry carries zero for both headers.
A `reclaim` delivery reports the count including itself.
The runtime reads the same count through [`redelivery_count`](api:ruststream::IncomingMessage::redelivery_count), which counts the current delivery in both modes.
That is the count a [`max_attempts`](./dead-letter.md) cap reads.
A retried copy of an entry is a new entry, which Redis counts from one.
The copy carries the deliveries made so far in [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER), and `redelivery_count` adds them to Redis's count.
The copy the runtime publishes for a [`retry_after`](./retry-after.md) on a `reclaim` subscription without a [delay queue](./delayed-retry.md) counts one delivery for the entry it replaces, however often that entry was claimed.
The two headers above stay Redis's own, for the entry they arrive with.
An entry a crashed worker took and never settled counts towards the cap, although no process saw it fail.
A reclaiming read that found entries issues an `XPENDING` over their range to learn their counts.
Every other subscription has no count from Redis, and its cap counts through the runtime's retry-count header instead.

## Example

The handler logs both values with every attempt.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_acknowledgement_counts.rs#counts"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_acknowledgement_counts.rs#counts"
```

</TabItem>
</Tabs>

The cap at the mount site reads the same count: the third failed delivery goes to `payouts.dlq`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_acknowledgement_counts.rs#declaration"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_acknowledgement_counts.rs#declaration"
```

</TabItem>
</Tabs>
