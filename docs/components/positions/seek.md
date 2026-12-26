---
sidebar_position: 2
title: Seek
description: "A handler moves its group's cursor through the SeekHandle key; a delivery's Position key seeks back to that delivery."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Seek

A handler moves its group's cursor through the [`SeekHandle`](api:ruststream_fred::context::keys::SeekHandle) key; a delivery's [`Position`](api:ruststream_fred::context::keys::Position) key seeks back to that delivery.

`Ctx<keys::SeekHandle>` binds a [`RedisGroupSeeker`](api:ruststream_fred::RedisGroupSeeker) for the group the delivery came from.
A batch body reads the same key off its [`StreamBatchContext`](api:ruststream_fred::context::StreamBatchContext) with `ctx.context(keys::SeekHandle)`.
`seek(position)` takes a [`RedisGroupPosition`](./index.md) and moves the cursor of the whole group, every consumer of it included.
`seek` returns once Redis has moved the cursor, and a read blocked in `XREADGROUP` sees the move within one [`block`](../subscriptions/block.md).
What the subscription had read and not yet delivered when the seek began is dropped.
A read in flight during the seek delivers what lies after the new position, because Redis may have run it on either side of the move, so a seek back can deliver those entries twice, and ahead of the replayed ones.
A seek that fails, or whose future is dropped, drops nothing.
A seek to `end` reads the newest entry's id with `XREVRANGE` before it moves the group, and an entry added between the two is delivered.
A user without the right to `XREVRANGE` moves the group to `$` instead: the log names the right once, and a read in flight is delivered whole, so an entry from before the end may arrive.
`Ctx<keys::Position>` binds the position of the delivery itself; a seek there delivers that entry again and the entries after it.
The group's cursor is exclusive, so that position holds the id one below the entry's, and the crate computes it.
A seek leaves three things alone.
Entries delivered and not yet acknowledged stay in the pending entries list, where a [`reclaim`](../streams/reclaim.md) subscription can take them, and an entry claimed from that list is delivered wherever the cursor moved.
Entries already read that a seek forward stepped over stay in that list too: a [`claiming`](../streams/claiming.md) or a `reclaim` subscription claims them after `min_idle`, and a subscription that reads new entries never takes them.
Copies waiting in a delay queue are appended when they fall due, wherever the group reads, and [held entries](../acknowledgement/retry-after.md#a-held-entry) stay pending until theirs.
A seek back to before a held entry makes it part of the replay: a subscription that reads new entries gets it at once, as a new delivery, and the delay ends there.
A replayed entry is delivered as a new one: Redis starts its delivery count in the pending entries list over at one.
So a cap that reads that count, on a [`claiming`](../streams/claiming.md) or a `reclaim` subscription, counts from the replay, and the retry-count header the entry carries stays as it was.
Seeking is a stream's: a list and a Pub/Sub channel hand each value out once and keep no read position.
A seek after the service shut down returns an error.
A position that has to hold on every start belongs in [`start_at`](./start-at.md).

## Example

A batch that holds the void marker moves the group to the tail once it is billed, so the orders queued behind the marker are never billed.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_positions_seek.rs#seek"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_positions_seek.rs#seek"
```

</TabItem>
</Tabs>
