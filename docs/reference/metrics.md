# Messaging metrics

These instruments follow the OpenTelemetry messaging semantic conventions v1.45.0.
They describe library operation boundaries; Kafka's native client statistics require
a separate adapter and are not exported by this module.

| Instrument | Unit | Boundary |
| --- | --- | --- |
| `messaging.process.duration` | `s` | One explicit record or batch handler invocation |
| `messaging.client.operation.duration` | `s` | One nonempty logical send or offset commit invocation |
| `messaging.client.consumed.messages` | `{message}` | Records delivered at an explicit or managed receive boundary |
| `messaging.client.sent.messages` | `{message}` | Explicit actual per-record send-attempt observation |

Durations use the recommended explicit boundaries: 0.005, 0.01, 0.025, 0.05, 0.075,
0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, and 10 seconds. Trace and metric operation
observers share an epoch anchor, monotonic elapsed time, and business outcome.
Recording overhead is excluded from that elapsed time. Events and exceptions retain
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
callback latency. Aggregate batch failure cannot identify partial per-record attempts.
Consequently the wrappers do not automatically emit `messaging.client.sent.messages`.
`ProducerMetrics.recordSendAttempt` is an explicit integration hook for a caller that
owns the actual per-record send/callback boundary. Serialization failures before
send and merely created records must not call it.

## Delivery and processing

Receive counts delivery before handlers run, including failed/canceled handlers.
Empty input emits nothing. Processing and commit primitives do not count delivery.
An application retry of processing is another process observation, not another
delivery. A redelivery is another delivery. Managed receive spans describe chunk
delivery, not the underlying Java `poll` latency; no poll-duration histogram is inferred.
Transactional methods time sends inside the transaction; transaction setup, offset
registration, and transaction commit are outside the send duration.

## Dimensions and recording failures

Metrics include `messaging.system.name=kafka` and `messaging.operation.name`.
Client duration additionally includes `messaging.operation.type` (`send` or `settle`).
Consumer group and explicitly configured server endpoint may be included.
Concrete destination names are omitted by default. Opt into bounded topic names with
`withDestinationNames`, or use `withDestinationMapping` to return a
`KafkaMetrics.Destination.Template`. A template suppresses concrete destination and
partition dimensions. Multi-topic operations retain a template only when every topic
maps to the same template; they omit concrete destination and partition. A single
known partition is retained only with a concrete destination name. Successful sends
use acknowledgment metadata when available; failed or canceled sends retain input
metadata without inventing broker-assigned partitions.
Keys, offsets, client IDs, batch sizes, and arbitrary trace attributes are excluded.
Applications remain responsible for keeping configured group, endpoint, and destination
values bounded. Attribute mappings are evaluated at operation completion or delivery/attempt recording.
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
