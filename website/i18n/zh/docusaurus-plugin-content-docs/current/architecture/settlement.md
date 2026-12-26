---
title: 结算
sidebar_position: 5
description: "ack、retry、drop 和 retry_after 在 Redis 流、可靠列表、简单列表和 Pub/Sub 上变成什么。"
---

import {Diagram} from '@site/src/components/Diagrams';

export const table = {
  "title": "每种结果在每种形式上发送的命令：读取新条目的流、认领式或回收式的流、可靠列表，以及没有确认的形式",
  "text": "以文字阅读本图",
  "outcome": "结果",
  "stream": "新条目",
  "claiming": "认领类",
  "reliable": "可靠列表",
  "none": "无确认",
  "ack": "ack",
  "retry": "retry",
  "drop": "drop",
  "ack-stream": "XACK",
  "ack-claiming": "XACK",
  "ack-reliable": "LREM",
  "ack-none": "不支持",
  "retry-stream": ["XADD 副本", "再 XACK"],
  "retry-claiming": ["保持", "待处理"],
  "retry-reliable": ["LPUSH", "再 LREM"],
  "retry-none": "不支持",
  "drop-stream": "XACK",
  "drop-claiming": "XACK",
  "drop-reliable": "LREM",
  "drop-none": "不支持"
};

export const delays = {
  "title": "流订阅提供 retry_after 的三种方式：进程中的副本、Redis 有序集合中的副本，或扣住待处理的条目",
  "text": "以文字阅读本图",
  "copyLane": "运行时副本",
  "zsetLane": "延迟队列",
  "claimingLane": "认领与回收",
  "outcome": "对流条目返回 retry_after(delay)",
  "copyAck": ["XACK", "原条目"],
  "held": ["副本保存在", "进程中：", "崩溃即丢失"],
  "republish": ["计时器触发时", "XADD 副本"],
  "zadd": ["ZADD 副本，", "再 XACK"],
  "zset": ["在 Redis 中，", "以到期时间", "为分值"],
  "sweep": ["由读取清扫：", "XADD 回到流"],
  "pending": ["扣在待处理", "条目列表中"],
  "claimed": ["延迟到期后", "再次读取"],
  "timer": "延迟",
  "due": "到期",
  "idle": "延迟"
};

# 结算

`ack`、`retry`、`drop` 和 `retry_after` 在 Redis 流、可靠列表、简单列表和 Pub/Sub 上变成什么。

<Diagram name="settlement" words={table} />

运行时用处理器返回的[结果](../components/acknowledgement/index.md)结算每次投递，本 crate 把结果映射到该形式自己的确认。流在订阅的组里用 `XACK` 确认。可靠列表用 `LREM` 把条目从它的处理中列表移除。简单列表和 Pub/Sub 没有可确认的东西，在那里结算会返回 `AckError::Unsupported`。结算命令走连接池，而不是订阅的读取客户端。

[new](api:ruststream_fred::stream::RedisStream::new) 流订阅上的重试把条目的副本追加到同一个流，然后确认原条目。两步之间崩溃，留下的是重复，而不是丢失。[认领式](api:ruststream_fred::stream::RedisStream::claiming)订阅和[回收式](api:ruststream_fred::stream::RedisStream::reclaim)订阅则通过待处理条目列表重试。它们什么也不追加，也不确认；订阅的读取把条目认领回来，id 不变，投递次数加一：认领式订阅在条目空闲达到 `min_idle` 之后，回收式订阅则立即。可靠列表先把条目推回队列，再把它从处理中列表移除。

## 带延迟的重试 {/* #retries-with-a-delay */}

<Diagram name="delay" words={delays} />

Redis 没有针对单个条目的延迟，因此流订阅用三种方式之一提供 [`retry_after`](api:ruststream::runtime::HandlerOutcome::retry_after)。在 `new` 订阅上，运行时默认确认原条目并持有一个副本，延迟到期时把副本发布回流。副本的重试计数加一。计时器触发前崩溃，副本就会丢失。

[`delayed_retry`](api:ruststream_fred::stream::RedisStream::delayed_retry) 配合 [`DelayedRetry::DurableZset`](api:ruststream_fred::DelayedRetry::DurableZset) 可以[把副本保存在 Redis 中](../components/acknowledgement/delayed-retry.md)。副本先加入一个以到期时间为分值的有序集合，然后原条目才被确认。每次读取先用 `XADD` 把到期的副本移回流上，每次最多 128 个，因此延迟的误差不超过一个 `block` 间隔。分值是挂钟时间的毫秒数，所以共享同一队列的各个服务，时钟应当一致。

认领式订阅和回收式订阅会[扣住待处理的条目](../components/acknowledgement/retry-after.md#a-held-entry)，直到延迟过去，延迟可以短于或长于 `min_idle`，并且不做副本。延迟期间服务崩溃或停止，条目会在 `min_idle` 之后回来。

列表订阅和 Pub/Sub 订阅使用运行时的副本，副本回到列表或频道。模式订阅的副本发往何处，在它的挂载点指定。

`max_attempts` 上限用两个计数之一统计尝试次数，用哪一个由订阅形式决定。认领模式和回收模式使用服务器在待处理条目列表中记录的投递次数。其他所有形式使用副本携带的重试计数消息头，延迟队列每一轮都会把它加一。
