# FAQ

Frequently asked questions about the Kafka Adapter Plus.

---

## Consumer — Batch Processing & Partitions

### In what order are partitions processed?

The order is determined by **Kafka, not the adapter**. `kafkaConsumer.poll()` fetches
records from all assigned partitions in a single broker request. The Kafka client returns
partitions in the order of the fetch responses — typically ascending by partition ID in
practice, but with no strict guarantee.

The adapter groups the returned records by partition and processes them sequentially:
all batches from the first partition, then the next, and so on. The offset order
**within** a partition is always ascending and guaranteed.

### Can a partition be starved — never processed while others keep receiving records?

No. `poll()` fetches **all** assigned partitions simultaneously in every cycle. If the
MPL log shows several consecutive entries for only one partition, it simply means the
other partitions had no remaining lag at that point — they were not skipped.

### Why do I sometimes see only one partition per poll cycle in the MPL?

Partitions accumulate lag independently depending on when and how much was produced.
Once a partition is caught up, `poll()` returns no records for it. Several consecutive
poll cycles showing a single partition is normal, correct behaviour — it means the other
partitions are already up to date.

### Which headers tell me how many records are in a batch and which partition they came from?

In batch mode the adapter sets the following headers on each iFlow execution:

| Header | Description |
|---|---|
| `CpiKafkaPlusRecordCount` | Number of records in this batch |
| `CpiKafkaPlusPartition` | Partition all records in this batch came from |
| `CpiKafkaPlusFirstOffset` | Offset of the first record in the batch |
| `CpiKafkaPlusLastOffset` | Offset of the last record in the batch |
| `CpiKafkaPlusPayloadSize` | Total payload size in bytes |

See [Kafka Headers](features/kafka-headers.md) for the full list.

### Why is `CpiKafkaPlusRecordCount` sometimes lower than the configured batch size?

A batch contains all records the adapter could fetch for one partition in one poll cycle,
up to **Max Records per IFlow Run (MPL)** (`batchSize`). There are several reasons why
fewer records are returned:

| Reason | Explanation |
|---|---|
| **Partition lag** | The partition simply had fewer records available than `batchSize` at that moment. |
| **`maxPollRecords` shared across partitions** | `max.poll.records` is a cap on the **total** records per `poll()` call across all partitions. If multiple partitions have records, each partition gets only a share of that budget — so a partition with high lag may still yield fewer than `batchSize` records per cycle. |
| **`max.partition.fetch.bytes`** | Kafka limits the bytes fetched per partition per request (configurable). If individual records are large, fewer fit within the byte limit even if the lag is high. |
| **Broker-side availability** | The broker returns what is currently available within the configured `fetch.max.wait.ms`. Under low-throughput conditions a poll may return fewer records than the maximum even when lag exists. |

A consistently low `CpiKafkaPlusRecordCount` combined with high lag is a signal to review
`maxPollRecords` and `max.partition.fetch.bytes` in relation to your average record size.

---

## Consumer — Offset & Delivery

### When are offsets committed?

With the default **After Successful Processing (At-Least-Once)** (`BATCH_COMPLETE`)
strategy, offsets are committed after each batch has been processed successfully. If the
iFlow fails, the record or batch goes to the Dead Letter Queue after its retries, if one is
configured. Without a DLQ, **Error Handling** decides: *Retry Failed Message* (default) retries
the same offset until it succeeds, *Skip Failed Message* skips it. No offset is ever committed past
a record that has not been processed, dead-lettered or deliberately skipped — a record whose DLQ
write fails is retried, and so is a record during which the adapter itself failed. See
[Error Handling Without DLQ](features/dead-letter-queue.md#error-handling-without-dlq).

With **Auto Commit (Periodic, may lose messages)** (`AUTO`), the Kafka client commits the
consumer position periodically instead of the adapter committing after each record or batch.
Records that were polled but not processed yet can be committed and lost, for example when the
integration flow is stopped while a long-running IFlow call is still in progress. This is not
recommended for production-critical scenarios, and it cannot be combined with **Drain Backlog**.

### What happens when a rebalance occurs during processing?

The adapter commits pending offsets for revoked partitions inside the rebalance callback
before handing them to another consumer. Records that were already fetched but not yet
committed will be redelivered to whichever consumer takes over the partition.

---

## Consumer — Connection & Health

### The consumer leaves its group between polls — what causes this?

If member IDs change about once a minute and lag stays flat, first check for a
[join that never completes](troubleshooting.md#consumer-rejoins-about-every-minute-and-lag-does-not-fall).
Scheduled consumers now wait at most 10 seconds between scheduler ticks so a pending join can finish
within the 30-second session timeout.

A separate cause is a long gap between polls. The adapter automatically sets `max.poll.interval.ms`
to `pollingIntervalSeconds + 10 min` (10 min with *Streaming (Continuous)*) so the consumer
keeps its group membership between polls. A consumer that does not call `poll()` within
`max.poll.interval.ms` gives its membership up. With static membership, which the adapter uses
whenever it knows the worker (`CF_INSTANCE_INDEX`, else the host name), it sends no `LeaveGroup`
but stops sending heartbeats, and the broker removes it after `session.timeout.ms` (30 s).
Under the consumer group protocol, the default since issue #326, the broker's
`group.consumer.session.timeout.ms` (default 45 s) takes the place of the 30 seconds.

To leave time for processing, the adapter starts no record, batch
or retry later than halfway through `max.poll.interval.ms` after a poll and leaves the rest to the
next poll (see [Dead Letter Queue](features/dead-letter-queue.md#retries-and-maxpollintervalms)).
A slow integration flow call can still run past the limit. Check `consumer.poll.intervalExceeded`
and leave room for processing and commits when setting downstream timeouts.

### After an undeploy, why do the partitions stay with the old consumer until its session expires?

Because of static membership, the consumer sends no `LeaveGroup` when the integration flow stops:
kafka-clients 4.4.0 sends it only for a member without `group.instance.id`. The broker keeps the
member's partitions until `session.timeout.ms` (30 s) has passed. A consumer that rejoins with the
same `group.instance.id` within that time, for example after a quick redeploy, gets them back
without a rebalance; otherwise the group rebalances after 30 s and the other members take over.

This describes the classic protocol (**Group Protocol** = *Classic*). Under the consumer group
protocol, the default since issue #326, the consumer does leave temporarily when it stops, but the
broker keeps a static member registered until its `group.consumer.session.timeout.ms` (default
45 s) has passed. A consumer with the same `group.instance.id` takes over at once; otherwise the
other members get the partitions after about 45 s.

The same `group.instance.id` is also why two integration flows must not share a
**Consumer Group ID**: see
[`poll: FencedInstanceIdException`](troubleshooting.md#poll-fencedinstanceidexception).

### Which group protocol does the consumer use, and how do I go back to the classic one?

Since issue #326 the sender uses the consumer group protocol (KIP-848) and falls back to the classic
protocol once per start if the broker rejects it; the tenant trace says which one each consumer
build uses (`consumer.groupProtocol.selected`) and why it fell back
(`consumer.groupProtocol.fallback`). To stay on the classic protocol, set **Group Protocol** to
*Classic* (metadata version 1.7; *Update Version* from 1.2 to 1.6, channels on 1.0 and 1.1 have to
be recreated) and redeploy the integration flow. See
[The consumer group protocol (KIP-848)](troubleshooting.md#the-consumer-group-protocol-kip-848).

---

## Consumer — Schema Registry

### Why do I get JSON although *Avro Output Format* is `XML`?

*Avro Output Format* (`avroOutputFormat`) applies to **Avro** values only. With **Deserialize Values
via Schema Registry** on, the adapter asks the registry for the schema type of each value's schema ID:
an Avro value is converted to JSON or XML, a JSON Schema value (`"schemaType": "JSON"`) is passed on as
JSON, only without the 5-byte Confluent header. The sender logs this once per consumer as ERROR
`consumer.config.ineffective parameter=avroOutputFormat value=XML … schemaType=JSON`.

To get XML from a JSON Schema topic, add a *JSON to XML Converter* after the sender in the integration
flow, and set *Avro Output Format* back to `JSON` to drop the log line. See
[Avro & Schema Registry](features/avro-schema-registry.md#json-schema-values-via-the-schema-registry).

---

## Producer

### Can I override the target topic or partition at runtime?

Yes. Set the following headers on the exchange before sending:

| Header | Description |
|---|---|
| `CamelKafkaTopic` | Overrides the topic configured on the endpoint (a batch receiver's own response header excepted, see [Producer Batch](features/producer-batch.md#headers)) |
| `kafka.PARTITION_KEY` | Target partition (numeric string) |
| `kafka.KEY` | Record key |

All three are evaluated per message. See [Kafka Headers](features/kafka-headers.md) for the full list.

### When does the receiver send a tombstone (a record with a `null` value)?

In single-message mode (**Batch Send Mode** `NONE`), whenever the message has **no body**: the
record is sent with a `null` value. With **Serialize Values as Avro** enabled, an empty body is sent
as `null` too. Without Avro, an empty body is sent as an empty value, which is not a tombstone.

On a compacted topic a tombstone with a key deletes all earlier records of that key, so make sure an
integration flow cannot reach the Kafka receiver with an empty body by accident. In batch mode a
tombstone is explicit: `value: null` (`JSON_ARRAY`) or an empty `<value/>` (`XML_LIST`), see
[Producer Batch](features/producer-batch.md).

### What happens if a message exceeds the Kafka message size limit?

The limit applies to each Kafka record, not to the CPI message as a whole. With **Batch Send Mode**
`NONE` the whole message body is one record. With `JSON_ARRAY` or `XML_LIST` every element of the
batch is a record of its own, so only the size of the largest element counts, not that of the
batch.

A record larger than **Max Request Size (KB)** (`maxRequestSizeKb`, default 5120 KB) is rejected
by the Kafka client with a `RecordTooLargeException` (error code `KP-PROD-003`, classification
`FATAL_DATA_ERROR`), and the message fails. Raise **Max Request Size (KB)** and make sure the broker
accepts records of that size as well (`message.max.bytes` on the broker, `max.message.bytes` on the
topic); otherwise the broker rejects them with the same exception. Smaller batches do not help when
a single element is too large.
