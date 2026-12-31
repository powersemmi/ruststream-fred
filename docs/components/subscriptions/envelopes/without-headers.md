---
sidebar_position: 1
title: Without headers
description: "NoOp is the envelope of a client that knows nothing of headers: the value is the payload."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Without headers

[`NoOp`](api:ruststream_fred::envelope::NoOp) is the envelope of a client that knows nothing of headers: the value is the payload.

A delivery read through it carries none of the message's headers, and a publish through it that carries one fails with an error that names the header and the destination.
The delivery count and the idle time a claiming read reports stay.

`max_attempts(1)`, a `dead_letter(..)` on its own, and the two together allow one attempt.
The service starts, and with `.dead_letter("jobs.dead")` the first failure sends the payload, whole, to `jobs.dead`.
`max_attempts(1)` without a dead letter drops that delivery.
On a stream with [`delayed_retry`](../../acknowledgement/delayed-retry.md), a `retry_after` under a dead letter alone goes back through the delay queue, and `max_attempts(1)` beside it sends the delivery to the dead letter too.
A cap above one [needs a count](#a-cap-needs-a-count) of the attempts, and only Redis keeps one here.

## Example

In this service one list holds bare JSON and another the broker's envelope, and every reply names its origin:

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_subscriptions_noop.rs#noop"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_subscriptions_noop.rs#noop"
```

</TabItem>
</Tabs>

## A retry

A retried message comes back as the payload alone.
`retry()` on a stream or a reliable list gives it to the subscription again.
A plain list and a Pub/Sub channel give a message out once, with any envelope, so `retry()` brings nothing back there.
`retry_after` sends a copy to the same list, channel or stream after the delay, and every subscriber of a Pub/Sub channel receives it.

## A cap above one needs a count {/* #a-cap-needs-a-count */}

A service whose handler reads `RedisList::new("jobs")` through `NoOp` with `.max_attempts(nonzero!(3u32))` does not start:

```text
ruststream: subscription failed: subscription `jobs`: `max_attempts(3)` cannot be applied: nothing counts the attempts. Redis keeps no count of how often a list element was delivered, and this subscription reads the payload alone (an envelope without headers, such as `NoOp`). A list has no mode in which Redis counts: give it an envelope with headers, which its producers write too. Or declare `max_attempts(1)`, which ends a message at its first failure and needs no count, or remove `.max_attempts(..)`
```

Nothing counts the attempts of this list, so the cap could never act, whichever publisher `.out_retry(..)` names.
To keep the cap, read a stream with [`claiming`](../../streams/claiming.md) or [`reclaim`](../../streams/reclaim.md), where Redis counts, or give the subscription an envelope with headers, which its producers write too.
A bare `#[subscriber("jobs")]` on a broker built with `.envelope(NoOp)` is refused too, and the error lists the framework's general ways out.

A `reclaim` subscription whose user may not renew a held entry appends no copy on a retry: the entry stays pending and comes back after `min_idle`, and Redis goes on counting.

## A reply under a publish layer

A service with a publish layer on the app and a subscription that reads `NoOp` starts.
A retry copy to a destination without headers leaves without the headers of the layer, and a warning says so.
A reply through `NoOp` under a publish layer that writes headers is refused when it is sent, also with a policy named on `.out_reply(..)`, and the delivery it answers is acknowledged:

```text
WARN message=publishing the message failed and is not repeated; the message is lost unless the broker took it subscription=orders.legacy destination=accepted message_type=billing::Accepted error=a message to `accepted` cannot be published: the envelope carries no headers, and the message has the header `stamp`
```

Put the layer on a router of its own, with `Router::publish_layer`, beside the `NoOp` handlers.

A reply of a `NoOp` subscription can still carry a header where its own envelope has room for one: write it with `.transform(..)` on `.out_reply(..)`.
