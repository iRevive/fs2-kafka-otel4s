# Messaging metrics

These instruments follow the OpenTelemetry messaging semantic conventions v1.45.0.
They describe library operation boundaries; Kafka's native client statistics require
a separate adapter and are not exported by this module.

| Instrument | Unit | Boundary |
| --- | --- | --- |
| `messaging.process.duration` | `s` | One explicit record or batch handler invocation |
| `messaging.client.operation.duration` | `s` | One nonempty logical send or offset commit invocation |
| `messaging.client.consumed.messages` | `{message}` | Records delivered at an explicit or managed receive boundary |
| `messaging.client.sent.messages` | `{message}` | Records in successfully submitted batches; explicit physical-send observations are additive |

Durations use the recommended explicit boundaries: 0.005, 0.01, 0.025, 0.05, 0.075,
0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, and 10 seconds. Trace and metric operation
observers share operation boundaries and business outcome. Span start and end use
wall-clock readings; histogram durations use monotonic elapsed time. Their durations
can differ, particularly when the system clock is adjusted. Completion recording
overhead is excluded from both measurements. Submission counter
recording happens inside the logical send interval. Events and exceptions retain
the backend recording timestamp, independently of the frozen operation end. Recording
an exception does not force its timestamp to match span end. Metrics remain active when
spans are disabled or unsampled. Error measurements add `error.type`; cancellation
uses `canceled`. Custom span finalization does not reclassify metric outcomes.

## Deferred sends

fs2-kafka submission returns an acknowledgment effect. Timing begins before
submission and ends at the first terminal acknowledgment evaluation, including any
caller delay before evaluating it. Outer submission failure/cancellation also
finishes the observation. Repeated acknowledgment evaluations still evaluate the
original effect, while only the first terminal outcome records telemetry. Concurrent
awaits race for that ownership. An abandoned acknowledgment stays unfinished: no
background fiber awaits it and no broker callback completion is inferred.

This is a logical application send duration, not a direct measurement of Kafka's
callback latency.

## Sent-message counts

`produce` automatically increments `messaging.client.sent.messages` after the outer
submission effect succeeds, before returning its acknowledgment effect. It counts
the submitted records by input topic and explicit partition, applying the configured
destination policy. It does not invent broker-assigned partitions or wait for acknowledgment.
Abandoned, repeated, failed, or canceled acknowledgments do not change this count;
each successful evaluation of the outer submission counts again. Empty batches emit nothing.

Failed or canceled outer submissions contribute no count, even if some records were
sent before a serialization error, synchronous send failure, or fail-fast callback
failure stopped submission. This deliberately undercounts partial submissions.
Successful submission establishes attempts, not successful delivery. Automatic counts
carry no `error.type`: later per-record broker outcomes cannot be inferred from an
aggregate acknowledgment. This is best-effort attempt counting, with incomplete failure
coverage and error attribution compared with the semantic convention's full contract.

`withoutSends` disables only logical send duration; `withoutSentCounts` disables the
sent counter. No background acknowledgment is started and no Kafka callback is installed.
`ProducerMetrics.recordSendAttempt` remains an additive hook for separately owned
physical send boundaries. Do not call it for records already counted by `produce`.
Serialization failures before send and merely created records must not call it.

## Delivery and processing

Receive counts delivery before handlers run, including failed/canceled handlers.
Empty input emits nothing. Processing and commit primitives do not count delivery.
An application retry of processing is another process observation, not another
delivery. A redelivery is another delivery. Managed receive spans describe chunk
delivery, not the underlying Java `poll` latency; no poll-duration histogram is inferred.
Transactional methods time sends inside the transaction; transaction setup, offset
registration, and transaction commit are outside the send duration.

For downstream offset streams, import `fs2.kafka.otel4s.metrics.syntax._` and use
`consumerMetrics.commitBatchWithin(n, d)` to measure batched commits. Import
`fs2.kafka.otel4s.syntax._` and use `consumerTelemetry.commitBatchWithin(n, d)` to
observe them with both enabled signals. Each original committer gets a separate
commit measurement; waiting for a batch is excluded. See the
[batched commit examples](low-level-api.md#batched-offset-commits-with-metrics-or-combined-telemetry).

## Dimensions and recording failures

Metrics include `messaging.system.name=kafka` and `messaging.operation.name`.
Client duration additionally includes `messaging.operation.type` (`send` or `settle`).
Consumer group and explicitly configured server endpoint may be included.
Concrete destination names are omitted by default. Opt into bounded topic names with
`withDestinationNames`, or use `withDestinationMapping` to return a
`KafkaMetrics.Destination.Template`. A template suppresses concrete destination and
partition dimensions. Partition IDs are omitted by default, independently of topic
names. Enable them with `withPartitionIds(true)`, or disable them again with
`withPartitionIds(false)`. Even when enabled, a partition ID requires a concrete
destination name and a uniquely known partition. This policy applies to all metric
instruments and does not change tracing attributes.
Multi-topic operations retain a template only when every topic maps to the same
template; they omit concrete destination and partition. Send duration measurements
use acknowledgment metadata when available; failed or canceled sends retain input
metadata without inventing broker-assigned partitions.
Keys, offsets, client IDs, batch sizes, and arbitrary trace attributes are excluded.
Applications remain responsible for keeping configured group, endpoint, and destination
values bounded. Attribute mappings are evaluated at operation completion or delivery/submission/attempt recording.
Keep mapping functions deterministic; disabled metrics do not evaluate their metadata
or destination mapping.

The factory requires an application-owned diagnostic sink. Runtime metric writes and
destination mapping failures are reported once and contained; failed writes are never
retried because they may already have recorded. Diagnostic failures are contained too.
Use a bounded sink independent of these instruments. Instrument creation errors remain
visible to the caller. Tracing setup/finalizer failures retain their tracing API behavior.

## Instrumentation ownership

The shared core owns submission/awaiting, managed consumer streams, and transaction
orchestration. Signal adapters prepare observer state and record completion; neither
signal separately runs the handler or acknowledgment. The combined facade skips
tracing adapters entirely when tracing is disabled.

Bind the original producer once. The library rejects another binding around a known
library-instrumented producer, preventing a second logical send owner. This guard
cannot identify arbitrary third-party wrappers or Java-agent instrumentation. Choose
one layer to own each send/delivery metric and disable overlapping instrumentation
when using an agent. Explicit nested process wrappers still describe separate
invocations; delivery primitives remain caller-owned boundaries.

Raw per-record send callbacks and actual poll intervals are hidden by the external
fs2-kafka API. Completing physical send/poll instrumentation requires hooks in that
upstream implementation. This module preserves logical await timing until those hooks
exist; it does not install an internal background await or infer physical completion.
