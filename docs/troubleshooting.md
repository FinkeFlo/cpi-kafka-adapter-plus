# Troubleshooting

This page is written for the situation where something has already gone wrong. It describes what the
adapter writes, where to find it, and how to read it. This is the *how*; see
[ADR 0004](adrs/0004-diagnostic-logging-contract.md) for the *why*.

Two diagnostic channels are available: the **tenant trace file** (always) and the **Message
Processing Log** (per-message, when a failure occurs during an exchange). Both are described here.

## Why the adapter logs the way it does

Three properties of the SAP Cloud Integration runtime shape every logging decision in this adapter.
They are not obvious, and each one has previously caused a real incident to go undiagnosed.

**Only `ERROR` reaches the tenant trace file.** `WARN`, `INFO` and `DEBUG` are invisible in
production. In one analysed corpus of 870,613 trace lines, 32,708 came from this adapter and *all*
of them were `ERROR` — including a `LOG.warn` statement that was known to execute. The practical
consequence for an investigation: **the absence of a `WARN` in the trace proves nothing at all.**
Anything that matters when something fails is therefore logged at `ERROR`, even when a lower level
would look more tasteful.

**The trace appender discards the `Throwable`.** A conventional `LOG.error("...", exception)` keeps
the rendered message and throws the stack trace away. The adapter therefore serialises the exception
— class, message, frames, the whole cause chain and any suppressed exceptions — *into the message
text*. That is why failure lines are long.

**`#` is not a safe field delimiter.** Trace records are `#`-separated, but the thread name itself
contains a `#` (for example `... thread #429917`), so a record splits into a variable number of
fields. Parse from the end of the line, or with a regular expression — never by fixed column index.

## Error codes

Every failure line carries a stable error code in the form `KP-AREA-NNN`. Quote this code in support
tickets: it identifies the failure class precisely and survives copy-paste better than a stack trace.

| Code | Symbol | Description |
|------|-----------|-------------|
| `KP-PROD-001` | `producer.init.failed` | Producer initialisation failed |
| `KP-PROD-002` | `producer.send.timeout` | Send timed out |
| `KP-PROD-003` | `producer.send.record_too_large` | Record too large for the broker's `message.max.bytes` |
| `KP-PROD-004` | `producer.send.serialization_failed` | Serialisation failed |
| `KP-TXN-001` | `txn.fenced` | Producer fenced (another instance took over the transactional id) |
| `KP-TXN-002` | `txn.failed` | Transaction failed |
| `KP-SEC-001` | `security.authentication_failed` | Authentication failed (wrong credentials, expired token) |
| `KP-SEC-002` | `security.authorization_denied` | Authorisation denied (ACL blocks the operation) |
| `KP-CFG-001` | `config.invalid_topic` | Invalid topic (does not exist, auto-create disabled) |
| `KP-CFG-002` | `config.json_schema_validation_failed` | JSON schema validation failed |
| `KP-META-001` | `metadata.fetch_timeout` | Metadata fetch timed out |
| `KP-META-002` | `metadata.monitor_state_fault` | KAFKA-10902 monitor fault (see below) |
| `KP-DLQ-001` | `dlq.delivery_failed` | Dead-letter queue delivery failed |
| `KP-FLOW-001` | `iflow.processing_failed` | The integration flow failed to process the records a sender handed to it. The cause is in the flow (mapping, script, receiver call), not in Kafka |
| `KP-SR-001` | `schema_registry.failed` | Schema Registry call failed |
| `KP-SR-002` | `schema_registry.value_unreadable` | A value cannot be read with the schema its ID has in the registry: not UTF-8 or not one JSON value behind a JSON Schema ID, Avro bytes that do not fit the schema, a schema type such as Protobuf, or a registry schema that cannot be used for validation |
| `KP-GEN-001` | `unclassified` | No code matched. Treated as unknown rather than guessed — see *Exception classification* below |

The symbol is not the operation token at the start of the log line; the two are separate
namespaces. Grep for the code (`KP-META-002`), which appears on every line that carries it, rather
than for the symbol.

`KP-GEN-001` means the adapter did not recognise the exception. It is not necessarily fatal — the
full cause chain in `error=` is the evidence. If the same `KP-GEN-001` recurs, report it so the
classification can be extended.

## Exception classification

Failure lines carry a `classification` field with one of four values. These drive the adapter's
automatic mitigation and tell you what to try next.

| Classification | Meaning | What to do |
|----------------|---------|------------|
| `RETRIABLE` | Transient failure (timeout, network blip, a Schema Registry that does not answer or answers 429 or 5xx). The adapter will retry automatically. | Wait. If it persists, check broker connectivity. |
| `FATAL_PRODUCER_UNUSABLE` | The producer cannot recover without being rebuilt (fenced, auth revoked, bad broker version). | The adapter rebuilds the producer automatically. Check credentials, ACLs, broker version. |
| `FATAL_DATA_ERROR` | A problem with the record itself (too large, invalid topic, serialisation failure, another registry answer such as 401, 404 or 422). No producer rebuild will help. | Fix the payload or configuration. |
| `UNKNOWN_FATAL` | The adapter does not recognise this exception. | Read the full `error=` field. Report it so the classification can be improved. |

`UNKNOWN_FATAL` is deliberately conservative: the adapter does not guess what went wrong, and the
cause chain is the evidence. On the receiver it is treated like `FATAL_PRODUCER_UNUSABLE` in two
respects: the shared producer is rebuilt (at most once per rebuild backoff, `rebuildTriggered=true` on
the failure line), because an unrecognised failure may have left it unusable, and it counts towards
the node-fault escalation. It is never retried by
the producer retry, apart from the KAFKA-10902 monitor fault below.

One unrecognised failure is reported as `RETRIABLE` instead: a receiver send whose shared producer
was closed while the send was using it, by the rebuild after another message's failure or because
the integration flow was stopping. Kafka refuses such a send ("Cannot perform operation after
producer has been closed", "Producer is closed forcefully"), and the adapter puts "The shared Kafka
producer was closed while this send was using it …" in front of that message. The send lost a race
against the replacement of the client; that says nothing about the broker or the record, so it
triggers no second rebuild and does not count towards the node-fault escalation. The next message
uses a new producer, and with the [producer retry](features/producer-retry.md) on, a single message
that Kafka refused before buffering it is sent again on the new producer. A stopping integration
flow builds no new producer, so there the message fails with "The receiver for Kafka topic '…' was
stopped (the integration flow is stopping or was undeployed), so no new Kafka producer is built and
the message is not sent." Up to 1.4.1 such a send was reported as `UNKNOWN_FATAL`, or failed with a
`NullPointerException` when the rebuild had already discarded the producer.

## Finding the adapter's lines

Every line the adapter writes carries one marker and only one:

```
[CPI-KAFKA-PLUS-DIAG]
```

```bash
grep '\[CPI-KAFKA-PLUS-DIAG\]' trace.log
```

There is deliberately no second marker. An earlier version used a different one on four lines, which
happened to be the adapter start failures — so the single most useful grep missed exactly the lines
worth finding.

### Which node produced a line

The node address is the **second-to-last** `#`-separated field of a trace record, and the node index
is the last. This is not adapter output; the platform adds it. It is worth knowing about: in the
incident that motivated this page, every occurrence of a failure turned out to sit on **one worker
node out of seven**, which is what ruled out the broker, the topic configuration and the adapter's
own logic in a single step.

```bash
# Distribution of failures across nodes
grep '\[CPI-KAFKA-PLUS-DIAG\]' trace.log | grep -E 'producer\.batch\.record\.(send|await)' \
  | awk -F'#' '{print $(NF-1)}' | sort | uniq -c | sort -rn
```

Compare that against the distribution of *all* lines. A failure count that is concentrated on one
node while overall traffic is spread evenly is a node-local problem, not a Kafka problem.

## Reading a failure line

Failure lines are flat `key=value` sequences. A value is wrapped in single quotes if it is empty or
contains a space, an `=` or a quote; a quote inside such a value is **doubled**. So a lone `'` always
ends the value and `''` always means a literal quote — which matters here, because Kafka quotes topic
names in its own exception messages and those messages end up inside `error=`.

```
[CPI-KAFKA-PLUS-DIAG] producer.batch.record.send producerPath=SHARED phase=SYNC_SEND
  clientId=… topic=… recordIndex=0 batchSize=3 bufferedRecords=0 elapsedMs=12
  thread=… error='…' STACK …
```

### Field reference

| Field | Meaning |
|---|---|
| *(first token after the marker)* | The operation, e.g. `producer.batch.record.send`, `producer.init.failed`, `producer.send.monitorFaultRetry` |
| `phase` | `SYNC_SEND` — `send()` threw synchronously, the record never entered the accumulator. `AWAIT_FUTURE` — the record was accepted and failed later. Only the first is safe to retry |
| `producerPath` | `SHARED` (non-transactional) or `TRANSACTIONAL`. Check this before investigating anything transactional |
| `topic` | Target topic |
| `recordIndex` | Position in the batch. A failure at `0` typically means the metadata wait, not the payload |
| `batchSize` | Size of the batch |
| `elapsedMs` | Time since the batch started |
| `thread` | Worker thread. Several distinct threads failing points at a node-wide condition rather than one poisoned thread |
| `mplId`, `applicationId`, `exchangeId` | Correlation to one integration-flow message; `mplId` is what the monitor is searchable by |
| `consecutiveFailures` | Consecutive failures on this producer. Governs reconnect only, never whether something is logged |
| `classification` | One of `RETRIABLE`, `FATAL_PRODUCER_UNUSABLE`, `FATAL_DATA_ERROR`, `UNKNOWN_FATAL` (see above) |
| `errorCode` | Stable error code, e.g. `KP-PROD-002` (see above) |
| `producerDiscarded`, `consequence`, `durationMs`, `attemptsSinceLastSuccess` | Emitted on the separate `producer.rebuild.outcome` line, not on the failure line (see [Producer rebuild tracking](#producer-rebuild-tracking)). A rebuild is not reported inline — correlate by `clientId`, then look for `producer.rebuild.effect` with `outcome=RECOVERED` to see whether it actually helped |
| `retryOutcome`, `retryCount`, `batchRetriesLeft`, `stopReason` | Outcome of the bounded retry described below |
| `error` | Serialised exception: class, message, frames, then `CAUSED_BY` per cause level and `SUPPRESSED` where present |

### Choosing what to investigate

1. **`producerPath` first.** It costs nothing and rules out half the code. An earlier investigation
   spent its effort on the transactional path for failures that had all occurred on the shared one.
2. **`phase` next.** `SYNC_SEND` means nothing was ever handed to Kafka. `AWAIT_FUTURE` means it was.
3. **`thread` and the node field.** One thread suggests a local problem; many threads on one node
   suggest the node; all nodes suggest the broker or the configuration.
4. **`error` last.** By then you know where to read it.

## `IllegalMonitorStateException: current thread is not owner`

This one has a specific, known cause and the adapter handles it, so it is worth recognising.

It comes from [KAFKA-10902](https://issues.apache.org/jira/browse/KAFKA-10902), which is open and
unfixed. `ProducerMetadata.awaitUpdate` is `synchronized` and passes `this` to
`SystemTime.waitObject`, which enters the same monitor again and calls `Object.wait()` at monitor
recursion depth 2. Under conditions the JDK does not guarantee, the thread loses ownership and the
wait throws.

Two details make it identifiable from the message alone:

- `Object.wait()` is the **only** construct that produces the bare text `current thread is not
  owner`. `ReentrantLock` and the other `java.util.concurrent` locks throw the same exception type
  with a `null` message, so they cannot be confused with it.
- The adapter contains no `wait`, `notify` or `synchronized` block on the send path, so an occurrence
  did not originate in adapter code.

**What the adapter does about it.** The metadata for each topic is fetched once up front and
`metadata.max.idle.ms` is raised to one hour, so the vulnerable path is normally not entered at all.
The client default of five minutes discards the metadata of an idle topic, which meant a flow
producing less often than that hit the blocking metadata wait on *every* message. If the fault does
occur on a synchronous `send()`, it is retried — safely, because `KafkaProducer.doSend()` calls
`waitOnMetadata()` *before* `accumulator.append(...)`, so the record was never queued and cannot be
duplicated.

**How often it retries.** Three bounds apply and the first one reached stops it:

| Bound | Limit |
|---|---|
| Per record | 3 retries |
| Per batch | 5 retries in total, regardless of how many records the batch holds |
| Wall clock | Never past the existing batch deadline |

Worst case is five extra attempts and roughly 250 ms for a whole batch.

```bash
# Did the adapter recover from it, and how often?
grep 'producer.send.monitorFaultRetry' trace.log | grep -o 'retryOutcome=[A-Z]*' | sort | uniq -c
```

`stopReason=BATCH_BUDGET_EXHAUSTED` or a run of `retryOutcome=FAILED` means the node is not merely
glitching. Redeploying or restarting the integration flow causes the workers to be placed again, and
the node field above is the evidence to attach to a ticket.

## Node fault escalation

When the same fault (keyed by exception class and error code) recurs **5 times within 20 minutes**
on one JVM despite the adapter's mitigation, a `producer.node.fault.escalation` line is emitted.
Only failed sends of the shared, non-transactional producer that are classified
`FATAL_PRODUCER_UNUSABLE` or `UNKNOWN_FATAL` count; a `RETRIABLE` failure such as a timeout or a
`FATAL_DATA_ERROR` never escalates, however often it recurs.
This is the single most actionable diagnostic line the adapter can produce: it means the node is
experiencing a persistent problem that automatic recovery cannot fix.

```
[CPI-KAFKA-PLUS-DIAG] producer.node.fault.escalation faultClass=java.lang.IllegalMonitorStateException
  errorCode=KP-META-002 classification=UNKNOWN_FATAL countInWindow=5 windowMinutes=20
  producerPath=SHARED clientId=… topic=… thread=… advice='The same fault has recurred 5 times
  within 20 minutes on this JVM despite mitigation…' jvmUptimeMs=… jvmThreadCount=… …
```

The line always carries the JVM state (`jvmUptimeMs`, `jvmThreadCount`, `jvmHeapUsedMB`, …); with
`diagnosticsLevel` `FULL` it also carries a bounded thread dump (`threadDump`).

**What to do:**

1. Extract the node address from the trace record's second-to-last `#`-separated field.
2. Compare it against the distribution of all failures (see the grep recipe above). If the fault is
   concentrated on one node while traffic is spread evenly, the problem is node-local, not Kafka.
3. Collect the evidence (error code, classification, node address) and open a support ticket
   requesting that the node be recycled or the integration flow redeployed.

The 20-minute window starts at the first occurrence of a fault, and the escalation fires at most
once per window, at the fifth occurrence. Successful sends do not reset the window: a fault that
stops and returns within the same 20 minutes does not fire again. The count starts over only when
the window has expired or when a different fault occurs, so two faults that alternate never
escalate.

## Producer rebuild tracking

When the adapter rebuilds the receiver's shared producer (after a `FATAL_PRODUCER_UNUSABLE` or
`UNKNOWN_FATAL` classification, at most once per 30-second rebuild backoff), two events report the
outcome:

- `producer.rebuild.outcome` — emitted right after the rebuild. The rebuild closes and discards the
  producer, and the next send builds a new one, which the line states in `consequence`. It reports
  whether there was a producer to discard (`producerDiscarded`; `false` when another message's
  rebuild or a stop of the integration flow had discarded it already), how long closing it took
  (`durationMs`), and how many rebuild attempts have occurred since the last successful send
  (`attemptsSinceLastSuccess`). Up to 1.4.1 the line carried `producerRecreated` instead, which was
  always `false`: at that moment no new producer exists yet.

- `producer.rebuild.effect` — emitted on the **next successful send** after a rebuild, confirming
  that the rebuild actually helped (`outcome=RECOVERED`).

If the new producer cannot be built, the next send logs `producer.init.failed` with the cause. If a
`producer.rebuild.outcome` is followed by another send failure (rather than by a
`producer.rebuild.effect`), the rebuild did not help. Check the error code and classification on the
subsequent failure line.

## Dead-letter producer rebuild tracking

The dead-letter producer heals itself the same way, and the equivalent events are
`dlq.producer.rebuild.outcome` and `dlq.producer.rebuild.effect`. Read them the same way: an
`outcome` line followed by `effect outcome=RECOVERED` means the record reached the dead-letter topic
on the replacement client; `effect outcome=STILL_FAILING` means it did not, and the exception on
that line is the one to investigate.

Two fields on `dlq.send.failed` decide what to do next:

| Field | Meaning |
| --- | --- |
| `rebuildJustified` | Whether the classification says a fresh client could help. `false` for `RETRIABLE` and `FATAL_DATA_ERROR` — a record the broker rejects will be rejected by a new client too, so no rebuild is attempted |
| `rebuildEscalated` | `true` when the classification did *not* ask for a rebuild but three consecutive sends have failed, so one is attempted anyway. This is what stops a "retriable" verdict from becoming a permanent stall |
| `consecutiveFailures` | Consecutive dead-letter send failures. Any value above 1 means the partition is not advancing |
| `rebuildBackoffElapsed` | `false` means a rebuild was skipped only because one happened moments ago. A run of these is a record being redelivered, not a new fault |
| `rebuildTriggered` | The decision all of the above produce. If this stays `false` while sends keep failing, the cause is in the record or the broker, not in the client |
| `duplicateRisk` | `true` when the first attempt failed after the record had already been accepted (`phase=AWAIT_FUTURE`), so the retry may have written the record twice. Deduplicate on `CpiKafkaPlusDlqOriginalTopic` + `Partition` + `Offset` |

## Common situations

### A consumer stops advancing and no dead-letter records appear

This is the shape of a stalled consumer, and it is worth recognising because the symptom and the
cause sit far apart. A dead-letter send is what allows the offset to be committed: if the send
throws, nothing is committed, the partition is rewound to the record and retried after a backoff
(1 s, doubling up to 5 minutes), and every later message of that partition waits behind it. What you
observe is a partition whose committed offset does not move and a dead-letter topic that has stopped
receiving anything — while the integration flow keeps producing one failed message per retry, which
looks like a *processing* problem rather than a *dead-letter* problem.

Confirm it in this order:

1. Grep the trace for `dlq.send.failed`. The line carries the original `topic`, `partition` and
   `offset`, the serialised cause, and `consequence='offset not committed, record will be
   retried'`. It is followed by `consumer.partition.retry` with the same `offset` and the delay
   until the next attempt (`retryInMs`). The repeated offset in successive lines is the stalled one.
   If an earlier record of the same poll is still open too, the partition resumes there: `offset`
   is that record, and `blockedAt` the one whose dead-letter send failed.
2. Compare the group's committed offset with the partition's high watermark. A constant gap that
   equals the number of deliveries since the stall began confirms it.
3. Check whether a rebuild was attempted and what it achieved, using the fields above.

Note when counting dead-letter records that the adapter partitions them by the original record key,
so a multi-partition dead-letter topic spreads them across all partitions. Reading only partition 0
will make records look lost that are not.

### A channel does not start after updating to 1.4.2

1.4.2 rejects a few more settings at deployment. Every deployment error of a start check now has one
form, `'<UI label>' (<parameter>) must …, got: <value>`, for example
`'Max Poll Records' (maxPollRecords) must be at least 1, got: 0`. A text value is quoted, so an empty
value or spaces around it show.

* **Receiver:** a *Transactional ID Prefix* that makes the `transactional.id` of the last transaction slot
  longer than 249 characters. 1.4.1 checked the first slot only, whose id is one character shorter from
  11 *Max Concurrent Transactions* on, so this check can stop a channel that deployed before. Shorten the
  prefix by the number of characters the message gives.
* **Receiver:** *Max Request Size (KB)* or *Buffer Memory (KB)* below 1, a negative
  *Producer Batch Size (KB)*, or, with *Enable Schema Registry* and *Serialize Values as Avro* on, a
  *Schema Registry URL* that does not start with `http://` or `https://`.
* **Sender:** a *Dead Letter Topic* that Kafka refuses as a topic name: Kafka takes 1 to 249 characters
  from `a-z`, `A-Z`, `0-9`, `.`, `_` and `-`, but not `.` or `..` alone. With *Enable Schema Registry*
  and *Deserialize Values via Schema Registry* (up to metadata version 1.5 *Deserialize Values as Avro*) on, a *Schema Registry URL* that does not start with `http://` or
  `https://`.
* **Both:** a *Bootstrap Servers* entry that Kafka cannot read as `host:port`, such as `broker1` or
  `b1:9092;b2:9092`, or whose port is above 65535, and, with a SASL *Security Protocol*, a
  *SASL Mechanism* other than `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`.

Apart from the *Transactional ID Prefix*, these values never worked: each failed at the first poll, send,
dead letter or Schema Registry call instead. A sender with such a *Dead Letter Topic* may still have run
without a problem, because only its first dead letter fails, and that record then blocks its partition
(see [When the DLQ Write Fails](features/dead-letter-queue.md#when-the-dlq-write-fails)). Fix the value and
redeploy.

1.4.2 also deploys a few values that failed before. Spaces around a number, a switch, a credential alias,
the *Bootstrap Servers* or the *Schema Registry URL* are removed, an empty entry in *Bootstrap Servers*,
such as after a trailing comma, is dropped, and *Auto Offset Reset*, *Compression Type* and
*Acknowledgments* take Kafka's keywords in any letter case, such as `LATEST`, `GZIP` or `ALL`. The
*Consumer Group ID* and the *Transactional ID Prefix* keep their spaces: they identify the channel to
Kafka.

### A channel does not start after updating to 1.4.1

1.4.1 rejects settings that could never work at deployment instead of failing at every poll or send. The
deployment error names the field.

* **Sender:** an empty *Consumer Group ID*, an *Offset Commit Strategy* other than `BATCH_COMPLETE`/`AUTO`,
  *Max Poll Records* below 1, a negative *Fetch Min Bytes*, *Fetch Max Wait (ms)*, *Poll Timeout (ms)* or
  *Retries before DLQ (additional attempts)*, *Max Records per IFlow Run (MPL)* below 1 in batch mode, or a
  *Dead Letter Topic* that is also a source topic or has spaces around its name.
* **Receiver:** an unknown *Batch Send Mode*, *Delivery Timeout (Seconds)* below 1, or a
  *Subject Name Strategy* other than `TopicNameStrategy` with Avro serialization.
* **Both:** empty *Bootstrap Servers*, or a *JSON Schema* that is not valid JSON while
  *Enable JSON Schema Validation* is on (on the receiver from 1.4.2 on with *Batch Send Mode* `NONE`
  only, the one mode that validates).

The message gives the UI label and the parameter name, e.g. `'Batch Send Mode' (producerBatchMode)`.

These channels did not work before either; fix the value and redeploy.

### A channel does not start: "does not know the parameter"

The deployment fails with
`… because of The deployed Kafka Adapter Plus <version> does not know the parameter <name>. …`,
and the trace has `endpoint.parameters.unknown`. The integration flow was saved with a newer adapter
version than the one deployed on the tenant, which therefore receives a parameter it does not have yet.
The adapter in the package then shows an update, for example `DEPLOYED | v1.6.1 -> v1.7.0`. Deploy the adapter first, then
deploy the integration flow again ([VERSIONING.md, iron rule 6](../VERSIONING.md#iron-rules)).

An adapter older than the version that introduced this message reports Camel's own error instead:
`Failed to resolve endpoint: cpi-kafka-plus://… due to: There are 1 parameters that couldn't be set on the
endpoint. … Unknown parameters=[{removeConfluentHeader=false}]`. The monitor usually cuts it off before
the parameter name; the tenant trace has the full line.

### Nothing from the adapter in the trace at all

Check the marker spelling first, then whether the flow ran at all. A *successful* send now produces
a periodic heartbeat line (`producer.heartbeat status=HEALTHY`) at most once every 5 minutes, so a
healthy producer is provably alive. If neither failures nor heartbeats appear, the flow did not run.

### `producer.heartbeat`

The throttled success heartbeat. Emitted at most once per 5 minutes when sends are succeeding, and
immediately on recovery after a failure. It carries `sendsSinceLastHeartbeat` so you can gauge
throughput. If the heartbeat is present but failures are absent, the producer is healthy.

### `runEmitCycle: alive`

The consumer's counterpart, and it behaves differently on purpose. Only `reason=STATE_CHANGE`
reaches the tenant trace file — it is written when the consumer's `initialized` state flips, so at
startup and whenever the consumer is torn down or rebuilt. The recurring `reason=INTERVAL` tick is
logged at INFO and is therefore visible on a local run but not on a tenant.

Do not use the absence of this line as an alarm, and do not use its presence as an all-clear. It
reports that the scheduler called `poll()`, which stays true while a partition does not advance at
all — the stall in the 1.2.7 dead-letter incident would have been accompanied by an unbroken series
of `alive` lines. To judge a consumer, use `closing consumer for reconnect`, the poll failure lines
and the committed offsets. Older adapter versions wrote the tick at ERROR, which is why they
contribute several hundred red lines per day and endpoint that mean nothing.

### `poll: closing consumer for reconnect`

Repeated poll failures crossed either the count threshold (5 consecutive) or the duration threshold
(60 s), so the consumer is closed and rebuilt on the next poll. `reason` says which threshold fired,
and both counters restart afterwards — the line therefore appears once per reconnect, not once per
failed poll, and seeing it repeat at a steady cadence means the outage is ongoing rather than that
the adapter is thrashing. The individual poll failures are logged separately with the cause.

The line also names the `groupProtocol` the consumer was built with. If it says `consumer` and the
consumer has not joined its group yet, it ends with a hint that **Group Protocol** = *Classic* forces
the channel onto the classic protocol: see
[The consumer group protocol (KIP-848)](#the-consumer-group-protocol-kip-848).

### Consumer rejoins about every minute and lag does not fall

Check the group state, member IDs and committed offsets across several cycles. If the group
repeatedly rebalances and offsets stay put, a Classic join may be timing out before the adapter
receives an assignment. The usual assignment and revocation lines can be absent.

This section applies to a consumer on the classic protocol: **Group Protocol** = *Classic*, or after
a fallback (`consumer.groupProtocol.fallback`). Under the optional consumer group protocol,
the client sends the heartbeats from its own background thread and the
broker assigns the partitions; the session timeout is the broker's `group.consumer.session.timeout.ms` (default 45 s), not 30 seconds.

Older versions could wait 60 seconds after a scheduled poll returned with a join pending, longer
than the 30-second session timeout. **Workaround:** set **Polling Interval (Seconds)** to 10 or
less and redeploy. This also processes records more frequently. Updated versions cap the scheduler
delay at 10 seconds without changing the configured [minimum between processing cycles](features/batch-processing.md#scheduled-default).

Look for these `[CPI-KAFKA-PLUS-DIAG]` events:

- `consumer.rebalance.failing`: the client reported at least three failed rebalance attempts
  within ten minutes and completed no rebalance in between. Logged on a new failure at most once
  every five minutes per consumer.
  Compare `failedTotal` and `rebalanceTotal` (successful rebalances) with the broker's group
  history. A join still pending need not increment the failure counter.
- `consumer.poll.intervalExceeded`: `elapsedMs` exceeded `maxPollIntervalMs` during processing
  or between polls. Partitions may move and records may be delivered again. Check slow iFlow
  calls and worker pauses; lower **Max Poll Records** if processing the poll takes too long.
- `consumer.stop.pollStillRunning`: the poll cycle was still active after the shutdown wait
  (normally 15 seconds). The cycle includes the integration flow call, so an undeploy during a
  call that takes longer also reports it. Check `thread` and `stack` for the blocked call. Closing
  the client can race with that call; check committed offsets after restart.

The cap covers the wait between scheduler ticks only. Long processing as such is not affected by
the 30-second session timeout: a member of a stable group keeps sending heartbeats in the
background, and only `max.poll.interval.ms` limits the time between two polls. One narrow case
remains, in either consumption mode: a poll that has just sent this member's own join request can
still return records. Until they are processed and the adapter polls again, the join stays
pending as described above. If member IDs keep changing while integration flow calls are slow,
lower **Max Poll Records** or shorten the call. `consumer.rebalance.failing` may appear, but a
join still pending need not increment the failure counter.

### `poll: FencedInstanceIdException`

Two consumers joined the same consumer group with the same `group.instance.id`, and the broker
fenced this one. The adapter uses static membership: the id is the *Consumer Group ID* followed by
the worker's Cloud Foundry instance index (`<groupId>-0`, `<groupId>-1`, …), or by the host name
outside Cloud Foundry. Two channels with the same group ID therefore collide on every worker index
they share: a copied integration flow that kept the group ID, two sender channels with the same
group ID, or two stages (DEV, QAS, PROD) on the same Kafka cluster.

The line says how long the consumer waits before it rejoins: 40 seconds plus up to 10 seconds,
doubling with each further fencing up to 2 minutes, and back to 40 seconds after a successful poll.
Meanwhile the channel reports a connection error. When it rejoins, it fences the other consumer in
turn, so the two take turns and both stall.

Under the consumer group protocol the same conflict shows up as `poll: UnreleasedInstanceIdException`
(the id is still owned by another member) or `FencedInstanceIdException`, and as
`GroupIdNotFoundException` "Group <g> is not a consumer group." when a classic member with the same
id took the group back. The two consumers no longer take turns: the one that holds the id keeps
consuming, and the second is refused with `UnreleasedInstanceIdException` after every cooldown for as
long as the first one runs. The cooldown starts at 50 seconds plus up to 10 seconds, since the broker
holds the old member for its `group.consumer.session.timeout.ms` (default 45 s), and doubles up to
2 minutes as above. A single such line after a worker restart is expected: see
[The consumer group protocol (KIP-848)](#the-consumer-group-protocol-kip-848).

Give each integration flow and each tenant its own **Consumer Group ID**, for example
`cpi-order-consumer-dev`, `-qas` and `-prod`. A new group ID starts without committed offsets, so
**Auto Offset Reset** decides where it begins. Transactional receivers have the same problem with
**Transactional ID Prefix**: two channels with the same prefix that write the same topic fence each
other's transactions (`ProducerFencedException`, error code `KP-TXN-001`).

### The consumer group protocol (KIP-848)

The sender stays on *Classic* unless **Group Protocol** (`groupProtocol`, metadata version 1.7)
is set to *Automatic*. With KIP-848 (`group.protocol=consumer`), the broker assigns
the partitions and owns the session and heartbeat timing
(`group.consumer.session.timeout.ms`, default 45 s); the adapter's CooperativeSticky assignor,
30-second session and 10-second heartbeat apply to the classic protocol only. These
`[CPI-KAFKA-PLUS-DIAG]` events tell which protocol a consumer uses:

- `consumer.groupProtocol.selected`: written for every consumer build, with `topic`, `groupId`,
  `groupProtocol` (`consumer` or `classic`) and `groupInstanceId`. A start normally writes one;
  a fallback, a reconnect or a rebuild after `consumer.groupProtocol.clientFailed` writes
  another. While the client cannot be created at all, the repeated attempts log it only at the
  cadence of `consumer.init.failed`.
- `consumer.groupProtocol.fallback`: the broker could not take the consumer under the consumer
  protocol before it joined, so it is rebuilt on the classic protocol for the rest of this start,
  without a cooldown. `reason`, `exception` and `message` say why:
  - `UnsupportedVersionException` ("The cluster does not support the new CONSUMER group
    protocol..."): the broker does not support KIP-848 (for example Kafka 3.9) or has the feature
    `group.version` at 0;
  - `GroupIdNotFoundException` "Cannot upgrade classic group <g> to consumer group because ...": the
    group is already running on the classic protocol and the broker refuses to upgrade it. The rest
    of the message says why: "online upgrade is disabled" (the broker's
    `group.consumer.migration.policy` is `disabled`), "the group size exceeds the consumer group
    maximum size" (the classic group has more members than `group.consumer.max.size`), "the group
    does not use the consumer embedded protocol", "the embedded consumer protocol is malformed" or
    "an unsupported custom assignor is in use".

  On such a broker every start of the channel, on every node, shows the same sequence:
  `consumer.groupProtocol.selected` with `groupProtocol=consumer`, this `consumer.groupProtocol.fallback`
  line, and on the next tick `consumer.groupProtocol.selected` with `groupProtocol=classic`. The
  fallback writes no `poll: FAILED` line and reports no connection error: the channel's connection
  status in the CPI monitor turns OK with the first successful poll on the classic protocol. Only
  the Kafka client itself logs the refused heartbeat and its fatal state at ERROR, under its own
  `org.apache.kafka.clients.consumer.internals` loggers. This is expected. The next start (redeploy, worker restart) tries the consumer protocol again and falls
  back again. Set **Group Protocol** to *Classic* to skip the attempt.
- `consumer.groupProtocol.clientFailed`: under the consumer protocol, the broker answered the
  group heartbeat with an error the client cannot recover from, for example
  `GroupIdNotFoundException` "Consumer group <g> not found." after the group was deleted,
  `GroupMaxSizeReachedException` for a full group, or an error code the client does not know. Such a
  client returns no records from then on without failing again, so the adapter closes it at once
  and builds a new one on the next poll (another `consumer.groupProtocol.selected`), which joins
  the group again; the channel reports a connection error until the new client has joined and
  polled. `exception` and `message` give the broker's answer, and before the first join `action`
  adds that **Group Protocol** = *Classic* forces the classic protocol. The emit poll writes a
  `poll: FAILED` line before it. If the new client fails too, the cause persists, and the adapter
  backs off: the next rebuild waits 10 s, and every further failure doubles the wait up to
  2 minutes (plus up to 2 s jitter), until a rebuilt client joins. `attempt` counts the failures in
  a row and `nextRebuildInMs` gives the wait (0 for the immediate first rebuild). The line, and
  the `consumer.groupProtocol.selected` line of the rebuild after it, repeat at most every
  5 minutes, with `rebuildsNotLogged` counting the rebuilds in between. A restart of the channel
  ends the backoff.
- `consumer.groupProtocol.stranded`: after a fallback, the classic member is refused with
  `InconsistentGroupProtocolException` because consumer-protocol members still hold the group and
  the broker's `group.consumer.migration.policy` is `disabled` (Kafka 4.2.2 and later). The
  consumer keeps retrying through the normal reconnect; the line, with `fallbackReason`, `message`
  and `action`, repeats at most every 5 minutes. Redeploy the integration flow once the
  consumer-protocol members of the group are gone, or have the broker policy changed.

Restarts with the same static `group.instance.id`:

- a clean stop (undeploy, redeploy) leaves the member registered until the broker's session has
  expired, but a consumer with the same id takes it over at once: in the tests it delivered again
  about 0.2 seconds after the start, with no cooldown;
- after a worker died without closing its consumer, the broker still holds the old member, and the
  new one gets `poll: UnreleasedInstanceIdException` and one cooldown of 50 seconds plus up to 10
  seconds. In the tests the first record arrived about 55 seconds after the start; under the classic
  protocol the new incarnation replaced the old member at once, without a cooldown. A
  cooldown that repeats means another consumer really uses the same id: see
  [`poll: FencedInstanceIdException`](#poll-fencedinstanceidexception).

**Back to the classic protocol.** Set **Group Protocol** to *Classic* and redeploy the integration
flow. Channels on metadata versions 1.0 to 1.6 already use Classic and need no change.
Each member switches on its next start. While other members still use the
consumer protocol, a classic member can join the group unless `group.consumer.migration.policy` is
`disabled`: with `disabled` it is refused from Kafka 4.2.2 on (`consumer.groupProtocol.stranded`
after a fallback), Kafka 4.0 accepted it. Once the last consumer-protocol member has left, the group
goes back to classic after about the broker's session plus one classic rebalance, with
`bidirectional` (the default) or `downgrade`; with `upgrade` it stays a consumer group whose classic
members keep consuming. The same holds for a rollback of the adapter to 1.6.1.

A rollback to 1.6.1 has one more consequence: the 1.6.1 ESA does not contain metadata line 1.7
(see `VERSIONING.md`). Every sender channel on line 1.7, that is every channel that got
**Group Protocol** with *Update Version*, also one switched to *Classic*, and every channel created
or recreated on 1.7, can then no longer be deployed (`This component … is not supported in Cloud
Integration profile`). Before upgrading channels to metadata version 1.7, decide whether
a rollback to 1.6.1 must stay possible.

### `class-warmup.*` at start-up

Four to five lines per adapter bundle revision, written once when the first Kafka endpoint of that
revision starts. `class-warmup.start` names the bundle revision and the runtime: `java`,
`javaVendor` and `camel` are the Java and Camel versions of the tenant. Then
`class-warmup.stage1.completed` (the adapter's own classes, synchronous),
`class-warmup.codecs.completed codecs=gzip:ok,snappy:ok,lz4:ok,zstd:ok lz4Implementation=JavaSafe`
(one compress/decompress round trip per codec so that the native libraries are extracted while the
bundle revision is still live; `lz4Implementation` is the LZ4 implementation Kafka uses, the pure
Java `JavaSafe` inside the bundle) and `class-warmup.stage2.completed` (every class in the bundle,
on a low-priority daemon thread, ~2 s on a tenant). `class-warmup.stage2.failures count=61` is
expected: those classes need optional libraries (grpc, jose4j, joni, asm) that are deliberately not
shipped. Review the list only if the count changes after a dependency upgrade.

Why this exists: deploying a new adapter version makes CPI purge the *old* bundle revision at once,
while every running integration flow keeps using its class loader. Any class or resource that had
not been loaded by then fails with `NoClassDefFoundError`/`ClassNotFoundException … bundle wiring …
no longer valid` or, for the compression codecs, `SnappyError FAILED_TO_LOAD_NATIVE_LIBRARY`. The
warm-up removes the lazy loads: every class of the bundle is loaded up front, and the codecs'
native libraries are extracted by a real round trip. Classes are loaded without running their
static initialisers, so a resource lookup from a static initialiser other than the codecs' is the
one path that can still fail — see `poll.bundle-wiring-invalid` below.

### `poll.bundle-wiring-invalid` / `send.bundle-wiring-invalid`

The route runs on a bundle revision that an adapter update has already replaced *and* a poll failed
on a class, link or native-library load. The line carries `classSpace=… stale=true` naming the
revision (`bundleId`, `bundleLastModified`, `loader`), and `action=redeploy the integration flow`.

Nothing inside that revision can repair this — rebuilding the consumer or restarting the Camel
route re-uses the same dead class loader and fails again on the next cold load (older versions
attempted exactly that, in a ~6 s loop). The adapter therefore stops polling, reports the state to
the integration-flow monitor once and repeats a reminder line every few minutes. Redeploy (or stop
and start) the integration flow; it then binds to the current adapter revision.

The producer has no polling loop to stop; instead every exchange that hits the dead class space
fails with the same message ("The adapter bundle was updated while this integration flow was
running … Redeploy the integration flow …") in the message-processing log, and the trace carries
one `send.bundle-wiring-invalid` line per minute with the same `classSpace` fields.

When to expect it: only for integration flows that were started on an adapter version *without*
the warm-up (older than this one) and are then updated across. Redeploy the Kafka integration flows
once after the first rollout of a warm-up-capable adapter; every later adapter update is
transparent to running flows. On an already warmed revision the line indicates a code path the
warm-up does not cover — please report it with the `classSpace` fields.

### `adapter.mpl.unavailable`

The Message Processing Log binding could not be resolved, so MPL traces will not be written for this
endpoint. It is reported once per endpoint rather than per message. The adapter itself continues to
work; only the MPL enrichment is lost.

### `producer.init.failed`

Initialisation failed. `bootstrapServers` and `securityProtocol` are in the line, and the serialised
cause chain usually names the problem directly — a rejected credential, a TLS handshake failure, or
an unreachable broker.

### `consumer.start.failed` / `producer.start.failed`

The channel did not start, so the IFlow deployment fails. Besides an invalid configuration, the
aliases the client will read are resolved here, sender and receiver alike. One the tenant does not
have fails with a message such as `'Credential Alias' (credentialAlias) '<alias>' could not be
resolved. Please deploy a User Credentials artifact with this name.` This covers **Credential Alias**
with a SASL protocol, **SSL Keystore Alias** with `SSL` or `SASL_SSL`, **Schema Registry Credential
Alias** when Avro goes through the registry, and **DLQ SASL Credential Alias** with the DLQ on and a
SASL protocol. Deploy the artifact or correct the field, then redeploy the IFlow.

A SASL credential with a line break fails the start in the same way: the cause names the alias, e.g.
`The password stored under 'Credential Alias' (credentialAlias) 'my-kafka-user' contains a line
break`, never the value. See [Authentication](security/authentication.md#cpi-secure-store).

If the Secure Store or the keystore cannot be asked at all, the start logs `alias.check.skipped` with
`parameter`, `alias` and `reason` and goes on; the client then reports the problem when it is built,
in `consumer.init.failed` or `producer.init.failed`. A DLQ alias that disappears after the start is
reported by the DLQ producer in `dlq.producer.init.failed`, when it resolves the alias.

### `producer.config.ineffective`

A receiver setting that has no effect, or not the one intended, with the rest of the configuration. It
is logged once at deployment, as ERROR so that it reaches the tenant trace, and the channel starts all
the same. `parameter` names the setting and `reason` says why:

* `enableTransactions` with *Batch Send Mode* `NONE`: transactions apply to batches only.
* `jsonSchemaValidation` with *Batch Send Mode* `JSON_ARRAY` or `XML_LIST`: the JSON Schema applies to
  single messages only. A batch is sent without validation, and the schema is neither checked at
  deployment nor compiled.
* `producerRetryMaxAttempts` above 1 with *Batch Send Mode* `JSON_ARRAY` or `XML_LIST` and
  *Enable Transactions* off: a partially sent batch cannot be retried without duplicating records, so
  batches are not retried.
* `producerRetryMaxAttempts` above 1 with transactional batching and 1 *Max Concurrent Transactions*:
  a retry holds the only transaction slot for up to *Total Retry Budget (Seconds)* and blocks every
  other send on the node meanwhile.
* `producerRetryMaxAttempts` above 1 with *Batch Send Mode* `NONE` and *Enable Idempotence* off: without
  idempotence a retry could duplicate the message, so single messages are not retried. Up to 1.6.0 this
  combination failed the start check when its worst case exceeded the retry budget.
* `securityProtocol` empty, as an externalized value can be: the Kafka client connects with `PLAINTEXT`,
  without TLS and without authentication, which works against a `PLAINTEXT` listener only. Up to 1.4.1
  this was not logged.

Up to 1.4.1 the two retry lines were WARN, which does not reach the tenant trace. Change the setting
if the line should go away.

### `consumer.config.ineffective` and `consumer.config.clamped`

A sender setting the adapter replaces with a working value, or one that does not take effect. It is
logged once, as ERROR, at deployment unless stated otherwise, and the channel starts all the same:

* `consumer.config.ineffective parameter=batchOutputFormat`: an unknown *Batch Output Format*; batches
  are formatted as `JSON_ARRAY`.
* `consumer.config.ineffective parameter=avroOutputFormat`: an unknown *Avro Output Format*; Avro
  records are converted to JSON.
* `consumer.config.ineffective parameter=avroOutputFormat value=XML topic=… schemaId=… schemaType=JSON`:
  *Avro Output Format* is `XML`, but a value's schema ID is a JSON Schema in the registry. XML applies to
  Avro values only; the JSON value is passed on as JSON. Logged once per consumer, when the first such
  value arrives rather than at deployment.
* `consumer.config.ineffective parameter=registrySchemaValidation value=true`: **Validate with Registry
  Schema** is on while **Deserialize Values via Schema Registry** is off, so no value is validated
  against a registry schema.
* `consumer.config.ineffective parameter=securityProtocol value=''`: an empty *Security Protocol*, as an
  externalized value can be; the Kafka client connects with `PLAINTEXT`, without TLS and without
  authentication, which works against a `PLAINTEXT` listener only. Up to 1.4.1 this was not logged.
* `consumer.config.ineffective parameter=removeConfluentHeader topic=… schemaId=…`: **Remove Confluent
  Header** is on, but a value on that topic starts with the Confluent header and no JSON follows it,
  such as Avro or Protobuf from Confluent's serializers. The value is passed on unchanged, header
  included, and without `CpiKafkaPlusSchemaId`. Logged once per consumer, when the first such value
  arrives rather than at deployment. For Avro, use **Enable Schema Registry** with **Deserialize Values
  via Schema Registry**; Protobuf is not supported.
* `consumer.config.clamped`: with **Auto-Pause on Errors**, a *Consecutive Error Threshold* or an
  *Initial Pause Duration (sec)* below 1 is used as 1, and an *Initial Pause Duration (sec)* above 900
  as 900, the longest pause there is. Up to 1.4.1 a value above 900 was cut without a line.

### `consumer.autopause.activated`

**Auto-Pause on Errors** paused the sender after `consecutiveFailures` failures in a row, for
`pauseSeconds`; `pauseCount` counts the pauses since the last success, each doubling the pause up to
900 s. One ERROR line per pause, so it reaches the tenant trace. Up to 1.6.0 this was a WARN line.

### `consumer.poll.timeLimit` and `consumer.retry.deferred`

The sender ended a poll early so that it calls `poll()` again in time. If a consumer does not call
`poll()` within `max.poll.interval.ms`, Kafka hands its partitions to another member of the group,
which processes the same records again. That limit is 10 minutes with *Streaming (Continuous)* and
*Polling Interval (Seconds)* plus 10 minutes with *Scheduled Polling*, at most 6 h 10 min. The
adapter therefore starts no record, batch or retry later than halfway through it after a poll:
`pollTimeLimitMs` is that half, `pollElapsedMs` the time since the poll.

* `consumer.poll.timeLimit`: records of the poll were not started. `offset` is the first of them;
  they come with the next poll. At most one line per poll.
* `consumer.retry.deferred`: retry `retry` of `maxRetries` for the record at `offset` would have
  started after the limit, `retryInMs` after its failed attempt. The partition is rewound to the
  record and paused until the retry is due, the other partitions keep flowing, and the next poll of
  the partition runs that retry instead of starting the record over. After its last retry the record
  goes to the dead-letter topic as before.

Neither line means that a record was lost or processed twice. If they appear often, the records of
a poll take too long: lower *Max Poll Records* (`maxPollRecords`), *Retries before DLQ (additional
attempts)* (`dlqMaxRetries`) or *Retry Delay (Seconds)* (`retryDelaySeconds`), or find out why the
integration flow is slow. A single flow call that takes longer than half of `max.poll.interval.ms`
can still exceed it. Up to 1.4.1 the adapter carried on regardless, and the consumer could lose its
partitions in the middle of a poll.

### `producer.metadata.prewarm outcome=FAILED`

The up-front metadata fetch did not succeed. This is not itself a failure: the send path performs the
same fetch and will report a more precise error. Treat it as a hint that the broker was slow or
unreachable at that moment.

A pre-warm whose producer is rebuilt or closed while it runs is not reported here. It is abandoned
with an INFO line ("Metadata pre-warm of topic '…' abandoned after … ms: the producer was replaced
while it ran (…)"), and the next send pre-warms the new producer. Up to 1.4.1 that race could appear
here as a `NullPointerException`.

## Message Processing Log enrichment

When a failure occurs during an exchange on a **sender** (consumer) channel, the adapter enriches
the Message Processing Log with structured information. This is available in the CPI monitor even
when MPL *tracing* is disabled (which is the default). Two channels are used, both
trace-independent.

A failing **receiver** (producer) channel writes none of these: the exchange fails with the
exception, and CPI writes the failed MPL entry itself — without the custom header properties, the
status event and the `KafkaAdapterError` attachment, whatever `writeMplErrorAttachment` says. Only
while trace is active does it add an error trace block with the cause chain. For the receiver, the failure line in the tenant trace (`producer.single.send`, `producer.batch.send`,
`producer.transactional.batch.send`, `producer.retry.*`) is the diagnostic. The only MPL entry
the receiver adds is the `KafkaRetryAttempts` property on a message that got through thanks to a
retry, see [Producer Retry](features/producer-retry.md#in-message-monitoring).

### Custom header properties

Four custom header properties are attached to the failed message's MPL entry:

| Property | Value |
|----------|-------|
| `KafkaAdapterErrorCode` | The stable error code, e.g. `KP-PROD-002` |
| `KafkaAdapterTopic` | The target topic |
| `KafkaAdapterProducerPath` | `SHARED` or `TRANSACTIONAL`, only when the failure carries a producer path |
| `KafkaAdapterRetryable` | `true` if the classification was `RETRIABLE`, otherwise `false` |
| `KafkaAdapterOriginalErrorCode` | Sender only, with a DLQ outcome: the code of the failure that sent the record to the DLQ, e.g. `KP-FLOW-001` |
| `KafkaAdapterDlqOutcome` | Sender only: `MOVED` if the record was written to the DLQ, `SEND_FAILED` if that write failed |
| `KafkaAdapterDlqTopic` | Sender only: the dead-letter topic of the outcome above |

These properties are visible in the monitor's message detail view and are searchable. They do **not**
require MPL tracing to be enabled — they are attached via `addCustomHeaderProperty`, which works
regardless of trace level.

### Status event

If the adapter can obtain an MPL handle with status support (`getMessageLogWithStatus`), it fires a
`FAILED` status event with the error code and a truncated error message. This marks the message as
failed in the monitor, making failures visible at a glance without opening each message.

### Attachment with the full error block

When `writeMplErrorAttachment=true` (default), the adapter attaches the complete error diagnostic —
including the full Java stack trace and all nested causes — to the message's monitor entry under
the name `KafkaAdapterError`. This is the one channel that is not subject to the
8,000-character line limit
of the tenant trace file, so when a cause chain is deep this is where to read it in full.

When a failed consume record is successfully routed to DLQ, the MPL status message now also
states that outcome directly (`moved to dead-letter topic <topic>`), so the routing result is
visible in the main MPL error text and not only in the attachment.

When the DLQ write itself fails, the message carries `KP-DLQ-001` and the status text names that
write and its root cause first, then the failure that sent the record there:

```
KP-DLQ-001: dead-letter write to <dlq topic> failed: <root cause class>: <root cause message> (original: KP-FLOW-001: <flow error>)
```

The attachment keeps the original failure under `Exception:` and adds a `--- DLQ Error ---` section
with the full stack trace of the failed write. Its context lists `dlqRootCauseClass`,
`dlqRootCauseMessage`, `consequence` and, for well-known causes, a `hint` (for example a record
without key on a compacted DLQ topic, missing `WRITE` on the DLQ topic, a DLQ topic that does not
exist, or a record larger than the topic accepts). The hint is added to the root cause, it never
replaces it. See [When the DLQ Write Fails](features/dead-letter-queue.md#when-the-dlq-write-fails).

Every failure is reported once by the adapter, in one MPL entry. A message whose record has a DLQ
outcome names the source topic as sender (`SAP_Sender`) and the DLQ topic as receiver
(`SAP_Receiver`), so it can be found in the monitor by either topic.

A second trace-independent channel writes the same four facts as adapter attributes
(`errorCode`, `topic`, `producerPath`, `retryable`) via `putAdapterAttribute`. It is redundant on
purpose: the two APIs surface in different places in the monitor depending on tenant configuration,
and neither had ever been verified to be visible, so the adapter writes both rather than betting on
one.

## Diagnostics level

The adapter's `diagnosticsLevel` option controls the verbosity of diagnostic output. Two levels are
supported:

| Level | Description |
|-------|-------------|
| `STANDARD` (default) | All failure paths log the full serialised cause chain. Sufficient for root-causing most production incidents. |
| `FULL` | Adds one thing: a bounded thread dump attached to `producer.node.fault.escalation`, capped at 20 threads and 10 frames each, with lock owners resolved. That dump is the only evidence that can settle a monitor-ownership question, and it is the reason `FULL` exists. |

`STANDARD` is fully diagnostic on its own. `FULL` costs nothing on a normal send: the thread dump is
taken only when a node-fault escalation fires, at most once per 20-minute window, and makes that one
line longer by up to about 5,000 characters. Switch to `FULL` while you investigate a node fault,
then switch back.

See [Configuration](configuration.md) for how to set this option.
