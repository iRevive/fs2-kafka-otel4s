# Low-level API

Use operation handles to choose where tracing starts and ends in your own Kafka loop.
They use the same configuration as the consumer and producer adapters. No tracing syntax import is needed.

## Consumer operations without a client

Supply metadata directly to trace a batch without a Kafka client:

```scala mdoc:silent
import cats.effect.IO
import fs2.Chunk
import fs2.kafka.{ConsumerRecord, ProducerRecords, ProducerResult}
import fs2.kafka.otel4s.trace.KafkaTracer
import fs2.kafka.otel4s.trace.ConsumerMetadata

def processBatch(
    records: Chunk[ConsumerRecord[String, String]],
    callback: IO[Unit]
)(implicit kafkaTracer: KafkaTracer[IO]): IO[Unit] =
  kafkaTracer
    .consumerSpans(ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, None)))
    .processBatch(records)(callback)
```

Each `ConsumerSpans` operation creates one span around your effect. You handle commits:

```text
Operation                                   Span created       Controlled by
------------------------------------------  -----------------  -------------------------
spans.process(record)(effect)                 process          withProcessSpanSetup
spans.process(committableRecord)(effect)      process          withProcessSpanSetup
spans.processBatch(records)(effect)           process batch    withBatchProcessSpanSetup
spans.receive(records)(effect)                receive          withReceiveSpanSetup
spans.receiveCommittable(records)(effect)     receive          withReceiveSpanSetup
```

Each span surrounds the supplied effect; none of these operations commits offsets. Empty batch operations run the
supplied effect without a span.

## Bound consumer operations

When you are already working with chunked or partitioned consumer streams, call the configured operations on
`tracedConsumer.spans`:

```scala mdoc:silent
import fs2.kafka.otel4s.trace.TracedKafkaConsumer

def processWithSelectedConsumer(
    records: Chunk[ConsumerRecord[String, String]],
    tracedConsumer: TracedKafkaConsumer[IO, String, String]
): IO[Unit] =
  tracedConsumer.spans.processBatch(records)(IO.println(records))
```

Use `spans.process(record)(effect)` for one record. Use `spans.receiveCommittable(chunk)(effect)`
to wrap an effect in a receive span.

## Offset-only commits

If your app or library commits offsets directly, wrap the commit effect with `commitOffsets` to trace it:

```scala mdoc:silent
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

def commitOffsets(
    offsets: Map[TopicPartition, OffsetAndMetadata],
    underlyingCommit: IO[Unit]
)(implicit kafkaTracer: KafkaTracer[IO]): IO[Unit] =
  kafkaTracer
    .consumerSpans(ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, None)))
    .commitOffsets(offsets)(underlyingCommit)
```

`commitOffsets` runs `underlyingCommit` inside a commit span. You supply the actual commit effect. An empty map runs
the effect without a span.

Commit spans include:

- Topics being committed.
- A partition when the map has exactly one topic-partition entry.
- An independent root context, even when an application span is active.

Offset-only commits have no record counts, record details, or message links.

Import `fs2.kafka.otel4s.trace.syntax._` to use
`kafkaTracer.consumerSpans(metadata).commitBatchWithin`, which traces each commit call.
The standard `fs2.kafka.commitBatchWithin` adds no spans.

## Producer operations without a client

For frameworks that own their producer, use `ProducerSpans` with explicit metadata and a send callback:

```scala mdoc:silent
import fs2.kafka.otel4s.trace.ProducerMetadata

def sendWithTracing(
    kafkaTracer: KafkaTracer[IO],
    records: ProducerRecords[String, String],
    send: ProducerRecords[String, String] => IO[IO[ProducerResult[String, String]]]
): IO[ProducerResult[String, String]] = {
  val spans = kafkaTracer.producerSpans(
    ProducerMetadata.Provider.constant[IO](ProducerMetadata(Some("orders-producer")))
  )
  spans.produce(records)(send).flatten
}
```

The callback must publish the records it receives, including injected headers.
Use `.flatten` to submit records and wait for acknowledgment. Skipping acknowledgment leaves the send span open.
Delaying acknowledgment evaluation includes that delay in the send duration. Repeated or concurrent evaluation still
runs the underlying effect each time; only its first terminal outcome annotates and finalizes the send span.
For nonempty input, acknowledgment runs with the context captured before sending, including baggage and custom values,
even if send spans are disabled. See [Producer acknowledgment](../getting-started/configuration.md#producer-acknowledgment).

A handle accepts different key and value types at each call. It uses the same configuration as the producer adapter.
You handle transactions.

`tracedProducer.spans` uses the bound producer’s metadata. To supply metadata separately, use:

- `Provider.fromProducer` to read and cache a live client’s ID. Failed lookups are also cached.
- `Provider.constant` to store metadata without retaining a client.

See [Configuration](../getting-started/configuration.md#resource-binding-and-tracer-reuse) for resource binding, tracer reuse, and metadata-provider lifetimes.

## Metrics and combined telemetry

The same two-level API is available for other signals:

| Factory | Caller-owned producer operations | Caller-owned consumer operations | Client bindings |
| --- | --- | --- | --- |
| `KafkaTracer` | `producerSpans(metadata)` | `consumerSpans(metadata)` | `producer(raw)`, `consumer(raw)` |
| `KafkaMetrics` | `producerMetrics` | `consumerMetrics(groupId)` | `producer(raw)`, `consumer(raw)` |
| `KafkaTelemetry` | `producerTelemetry(metadata)` | `consumerTelemetry(metadata)` | `producer(raw)`, `consumer(raw)` |

`KafkaTelemetry` also exposes `producerSpans(metadata)` / `consumerSpans(metadata)`
for tracing alone and `producerMetrics` / `consumerMetrics(groupId)` for metrics
alone. Each accessor respects its signal's configuration: a disabled signal passes
business effects through without recording it or enabling the other signal.
Tracing-only operations do not record metrics; metrics-only operations do not create
spans or inject headers and require no key renderer. Use the `*Telemetry` operations
when both signals should observe the same operation through one lifecycle.
The bound producer's `.spans` handle is also tracing-only, including on an
`InstrumentedKafkaProducer`. For caller-owned sends that need both signals, use
`telemetry.producerTelemetry(metadata).produce(records)(send)`.

Metrics-only handles require no tracer, context manager, key renderer, or tracing
metadata provider. Combined handles accept the existing `ProducerMetadata.Provider`
and `ConsumerMetadata.Provider` for tracing. Client bindings derive this metadata
from the raw client; metrics-only consumer binding reads the configured group without
resolving tracing client IDs.

Use the low-level handles for application-owned effects and the client bindings for
managed stream/transaction orchestration. Combined operations share one lifecycle;
calling separate trace and metric wrappers around the same effect does not establish
that shared ownership. Each explicit receive invocation represents another delivery.
Producer operations count records after successful outer submission without awaiting
acknowledgment. Failed/canceled submissions omit their unknown partial sends, and
automatic counts have no per-record broker error attribution. `recordSendAttempt`
is additive and must not recount records already observed by `produce`.

See [tracing and metrics together](../getting-started/telemetry.md) for compiled examples
and [metric semantics](metrics.md) for the observation boundaries.

## Batched offset commits with metrics or combined telemetry

Import `fs2.kafka.otel4s.metrics.syntax._` for `ConsumerMetrics.commitBatchWithin`,
or `fs2.kafka.otel4s.syntax._` for `ConsumerTelemetry.commitBatchWithin`:

```scala mdoc:silent
import fs2.Pipe
import fs2.kafka.CommittableOffset
import fs2.kafka.otel4s.ConsumerTelemetry
import fs2.kafka.otel4s.metrics.ConsumerMetrics
import fs2.kafka.otel4s.metrics.syntax._
import fs2.kafka.otel4s.syntax._
import scala.concurrent.duration._

def commitWithMetrics(metrics: ConsumerMetrics[IO]): Pipe[IO, CommittableOffset[IO], Unit] =
  metrics.commitBatchWithin(500, 15.seconds)

def commitWithTelemetry(telemetry: ConsumerTelemetry[IO]): Pipe[IO, CommittableOffset[IO], Unit] =
  telemetry.commitBatchWithin(500, 15.seconds)
```

Pass these pipes to `.through(...)` on your offset stream. Use offsets from the
consumer group bound to the metrics handle, or the consumer described by the
combined handle's metadata. Each batch retains the highest offset per partition
and original committer. Committers run concurrently, each with its own operation;
a failed or canceled commit stops the pipe.

Only commit execution is observed. Waiting for the batch emits no telemetry,
commits do not count delivery, and offset notifications do not supply a record
count. Disabled signals still commit normally; empty input emits nothing.
