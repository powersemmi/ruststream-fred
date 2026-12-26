---
sidebar_position: 2
title: Recovery
description: "recovery_zset starts a watchdog that returns entries a dead consumer left on its processing list, once idle min_idle."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Recovery

[`recovery_zset`](api:ruststream_fred::list::RedisList::recovery_zset) starts a watchdog that returns entries a dead consumer left on its processing list, once idle [`min_idle`](api:ruststream_fred::list::RedisList::min_idle).

A reliable list keeps no idle time of its own, so the subscription records every claim in the named sorted set, scored by the time of the claim.
Each read of the subscription sweeps the set and returns an entry claimed more than `min_idle` ago to the queue, where a live consumer takes it.
One instance claims an old record by moving its score to now (`ZADD XX INCR`), looks the entry up with `LPOS`, moves it with `LPUSH` onto the queue and `LREM` from the processing list, and then removes the record with `ZREM`.
A crash, a stop of the service or a lost connection on the way leaves the record in the set, and the entry is moved again `min_idle` later.
If it was on the queue already, it is handled twice.
An `LPUSH` that Redis refuses is tried again at the next read, and an `LREM` that it refuses `min_idle` later.
A claim the set refuses, as it can while a [cluster moves its slot](../broker/cluster.md#while-slots-move), is delivered all the same, and a warning says it is untracked.

An entry can lie on the processing list with no record: a consumer stopped between the move and the record, the set refused it, or the set expired.
The subscription compares the list with the set when it opens and then once per `min_idle`, reading both a page of 128 at a time.
It records an entry that two comparisons in a row found without one, so such an entry comes back within three `min_idle` of a running subscription.
While two instances sweep, equal payloads left by a crashed instance can lose their records, and such an entry then takes up to three `min_idle` longer to come back.
The next comparison also waits at least twenty times what the last one took.
A very long processing list therefore makes it rarer, and such an entry takes longer to come back.
The same comparison keeps a record left behind by a settled entry from returning an equal payload that is still being handled: a record is dropped when the list holds fewer copies of its payload than records.
Services that share one queue share the recovery set too: an entry recorded in another set counts as untracked.
An ack or a drop removes the entry's record from the set.
`min_idle` has no default, and a recovery set without it does not start.
It has to exceed the longest time one entry takes to handle: a slower handler has its entry returned and handled twice.
The sweep runs once per read, so the `block` interval sets how soon a due entry returns, and one pass moves at most 128 entries.
[`recovery_ttl`](api:ruststream_fred::list::RedisList::recovery_ttl) expires the set once no claim refreshes it.
When no consumer reads for longer than that, the records go, and the next subscription records the entries anew.
Set it above `min_idle` and the longest handling time.
`recovery_zset` turns the [reliable](./reliable.md) form on by itself.

## ACL rights

An ACL user of a service with a recovery set needs `LMOVE`, `BLMOVE`, `LPUSH`, `LREM`, `LPOS`, `ZADD`, `ZREM` and `ZRANGEBYSCORE`, and `PEXPIRE` with a `recovery_ttl`.
The comparison of the list with the set also needs `LRANGE` and `ZSCAN`.
A user without one of these two is served all the same: the recorded entries come back, and one warning names the missing right.
The subscription then stops comparing, so an entry without a record stays on the processing list, and a record left by a settled entry can return an equal payload that is still being handled.

## Example

An invoice claimed by a worker that died is sent by another one a minute later.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/redis_lists.rs#recovery"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/redis_lists.rs#recovery"
```

</TabItem>
</Tabs>
