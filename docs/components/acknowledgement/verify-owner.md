---
sidebar_position: 2
title: verify_owner
description: "With verify_owner a waiting entry is extended only while it is still this subscription's, checked and extended in one step on the server."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# verify_owner

With [`verify_owner`](api:ruststream_fred::stream::RedisStream::verify_owner) a waiting entry is extended only while it is still this subscription's, checked and extended in one step on the server.

It is a setting of a [`claiming`](../streams/claiming.md) or [`reclaim`](../streams/reclaim.md) descriptor, which [holds](./retry-after.md#a-held-entry) a delayed retry pending.
An extension that arrives late leaves alone an entry that another instance has by then.
Another instance still claims an entry whose extension came too late, once it has been idle `min_idle`.
It then handles the message before the delay is up, and the first instance logs a warning that the entry is no longer its consumer's.

A connection that breaks or stalls under the step does not fail the retry while another connection of the pool is up: the step runs again there, at once after a break and after a third of `min_idle` for a stall.
A held-up run that reaches the server after all can make the retry later by as long as it was held up.
On a `reclaim` subscription that can add up to one [`block`](../subscriptions/block.md), because its reader does not learn of the new time.

## Rights

The step is a server-side script.
The user needs `EVAL`, `EVALSHA`, `SCRIPT LOAD`, `XPENDING` and `XCLAIM` on the stream.
A missing right stops the start with an error that names it.
Before Redis 7.0 a missing `EVALSHA`, `XPENDING` or `XCLAIM` shows at the first retry instead, as a warning, and retries go on [without a hold](./retry-after.md#a-held-entry).
A [`new`](../streams/index.md) subscription holds nothing, so `verify_owner` on `RedisStream::new` refuses the start.

## When to take it

Without the setting a subscription [holds its entries](./retry-after.md#a-held-entry) with `XPENDING` and `XCLAIM` alone.
Take `verify_owner` in two cases:

- the network can hold a command up for longer than `min_idle`;
- the group is moved back while entries wait.

Elsewhere the default is enough, and it needs no right to run scripts.

## Example

A transfer the bank was busy for is sent again five minutes later, and stays pending all along.
The mount gives it five tries under a [cap](./dead-letter.md) and then moves it to `transfers.failed`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_acknowledgement_verify_owner.rs#verify_owner"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_acknowledgement_verify_owner.rs#verify_owner"
```

</TabItem>
</Tabs>
