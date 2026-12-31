---
sidebar_position: 2
title: An envelope of your own
description: "An envelope of the service's own implements Envelope: where the payload lies in a value, how the headers are read, and how a message is written."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# An envelope of your own

An envelope of the service's own implements [`Envelope`](api:ruststream_fred::envelope::Envelope).

`locate` finds the payload in a value, `headers` reads the headers, and `seal` writes a message.
Set `CARRIES_HEADERS` to `false` where the layout has no room for headers, and the envelope behaves [as `NoOp` does](./without-headers.md).
A stream entry keeps the sealed value in `_payload` unless the envelope overrides `entry_field` or the other entry methods.
A broker whose own envelope is one of the service's own, or `Framed` over a codec of the service's, registers itself with the test harness beside the tests: `ruststream::register_testable_broker!(RedisBroker<MyEnvelope>);`.
A subscription that reads through an envelope of the service's own, on a broker with another one, has its retry copies published through a policy that names it, `out_retry(Publish::new().envelope(MyEnvelope))`; the default publisher refuses that name, and the error names it.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_subscriptions_envelopes.rs#custom"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_subscriptions_envelopes.rs#custom"
```

</TabItem>
</Tabs>
