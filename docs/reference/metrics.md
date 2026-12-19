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
0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, and 10 seconds. Histogram durations use monotonic elapsed time and exclude completion recording overhead.
Submission counts are recorded inside the logical send interval. Error durations add
`error.type`, with `canceled` for cancellation.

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
`consumerMetrics.commitBatchWithin(n, d)` to measure batched commits. Each original committer gets a separate commit measurement, and waiting for a batch is excluded.
See the [explicit operations example](../getting-started/metrics.md#explicit-operations).

## Dimensions

Metrics include `messaging.system.name=kafka` and `messaging.operation.name`.
Client duration additionally includes `messaging.operation.type` (`send` or `settle`).
Consumer group and explicitly configured server endpoint may be included.
Use `withBootstrapServers` to take the first broker from Kafka bootstrap settings,
or `withServerAddress` to supply a logical endpoint directly.
Concrete destination names are omitted by default. Opt into bounded topic names with
`withDestinationNames`, or use `withDestinationMapping` to return a
`KafkaMetrics.Destination.Template`. A template suppresses concrete destination and
partition dimensions. Partition IDs are omitted by default, independently of topic
names. Enable them with `withPartitionIds`, or disable them again with
`withoutPartitionIds`. Even when enabled, a partition ID requires a concrete
destination name and a uniquely known partition. This policy applies to all metric
instruments and does not change tracing attributes.
Multi-topic operations retain a template only when every topic maps to the same
template; they omit concrete destination and partition. Send duration measurements
use acknowledgment metadata when available; failed or canceled sends retain input
metadata without inventing broker-assigned partitions.
Keys, offsets, client IDs, batch sizes, and arbitrary trace attributes are excluded.
Applications remain responsible for keeping configured group, endpoint, and destination
values bounded. Attribute mappings are evaluated at operation completion or delivery/submission/attempt recording.
Keep mapping functions deterministic. Suppressed measurements still resolve metadata
and run the setup policy, but skip destination mapping and metric writes.

Metric writes delegate directly to otel4s instruments. Supply deterministic, non-throwing
destination mappings. Instrument acquisition failures are visible to the caller.

## Measurement policy

`KafkaMetrics.Config.withMeasurementSetup` accepts
`MetricContext => Option[MeasurementSetup]`. `MetricContext` exposes the measurement
kind, a set of `MetricDestination(topic, partition)` coordinates, and an optional
consumer group. Topic and partition stay associated, including in multi-topic
batches. Message keys, offsets, outcomes, elapsed time, and measurement values are
not exposed to this policy.

`MetricDestination` exposes `topic` and `partition` through a sealed interface.
Construct values with `MetricDestination(topic, partition)`; equal coordinates
compare equal and can be used in sets.

| Measurement kind | Hook boundary and metadata |
| --- | --- |
| `SendDuration` | First terminal logical send completion; acknowledgment coordinates when available on success, input coordinates on failure/cancellation |
| `ProcessDuration` | Record or batch handler completion; input record coordinates and consumer group |
| `CommitDuration` | Commit completion; committed topic-partitions and consumer group |
| `SubmittedMessages` | Successful outer submission, per input destination bucket; no broker outcome is inferred |
| `SendAttempt` | Explicit per-record attempt recording; supplied coordinates |
| `DeliveredMessages` | Delivery recording before handlers, per destination bucket; consumer group when supplied |

A successful send with empty acknowledgment metadata falls back to input coordinates.
Unknown partitions appear as `None`. Submission and explicit attempt counts use the
same counter but have distinct policy contexts; explicit attempts remain additive.

`MeasurementSetup.default` omits destination and partition labels and includes the
consumer group when available. Setups support bounded destination mappings/names,
partition inclusion, and consumer-group inclusion. They preserve the destination,
template, and partition rules described above. Server address and port remain global
configuration. Instrument names, units, timing, outcome classification, and arbitrary
attributes cannot be changed through the setup.

A `None` setup suppresses one complete duration or one count bucket. It does not
suppress the business effect or change duration tracking and acknowledgment ownership.
A multi-topic duration is indivisible: rejecting any part through the policy rejects
the complete measurement. Returning `None` from a destination mapping instead retains
the measurement without a destination label. Rejected setups skip dimension mapping.

`withMeasurementSetup` replaces the existing policy, including earlier destination
and partition settings, modifiers, and `without…` helpers. `modifyMeasurementSetup` wraps that policy
and receives its current result, including `None`; it may suppress, transform, or
restore a setup. Modifiers compose in call order. `withDestinationMapping`,
`withDestinationNames`, `withPartitionIds`, and `withoutPartitionIds` transform only
retained setups, preserving suppression. The default policy retains every measurement
with `MeasurementSetup.default`.

The `withoutProcessing`, `withoutSends`, `withoutCommits`, `withoutDeliveryCounts`,
and `withoutSentCounts` helpers compose through the same policy. Each suppresses its
measurement kinds while retaining other setups. `withoutSentCounts` suppresses both
submission and explicit attempt counts. These helpers evaluate the earlier policy
before suppressing its result. A later modifier can restore a setup, and a later
replacement policy discards all earlier suppression. There are no independent global
enablement flags or precedence rules.

Suppressed measurements still resolve metadata and evaluate the policy. Suppressed
durations still incur timing and completion handling; rejected setups skip dimension
projection and metric writes. Empty operations skip hooks. Duration hooks run only
on completion: abandoned sends
never evaluate their duration hook, repeated or concurrent awaits record at most
one duration, and hook evaluation is outside the frozen elapsed interval. Policies
and mappings must be deterministic and non-throwing. They do not run inside a separate
error-isolation mechanism; telemetry failures follow the existing recording behavior.

## Instrumentation ownership

The shared core owns submission/awaiting, managed consumer streams, and transaction
orchestration. Signal adapters prepare observer state and record completion; neither
signal separately runs the handler or acknowledgment.

Bind the original producer once so each operation has one instrumentation owner.
Choose one layer to own each send/delivery metric and disable overlapping instrumentation
when using an agent. Explicit nested process wrappers still describe separate
invocations; delivery primitives remain caller-owned boundaries.

Raw per-record send callbacks and actual poll intervals are hidden by the external
fs2-kafka API. Completing physical send/poll instrumentation requires hooks in that
upstream implementation. This module preserves logical await timing until those hooks
exist; it does not install an internal background await or infer physical completion.

## Combining signals

Use the [`KafkaTelemetry` facade](../getting-started/telemetry.md) to compose
tracing and metrics through one operation lifecycle. Its metric configuration uses
the same per-measurement policy as the standalone factory.

## Experimental convention changes

Names and attribute types are pinned to the semantic-convention version represented
by the configured otel4s dependency. `MessagingMetricSpecSuite` checks emitted
metrics against its generated experimental specifications, including required and
allowed attribute keys. Tracing suites also use generated experimental attribute
expectations. Independent literal-name expectations pin the observable output.

When upgrading otel4s, review failures for renamed keys, changed types,
requirements, units, and histogram boundaries. These checks do not monitor newer
upstream specifications before a dependency update. Naming changes can affect
existing dashboards and alerts, so document them in the release notes.
