# Tracing and metrics together

Use `fs2-kafka-otel4s` for the combined facade, `fs2-kafka-otel4s-trace` for tracing alone,
or `fs2-kafka-otel4s-metrics` for metrics alone. The combined facade binds both signals to
one operation owner; handlers and acknowledgments are never evaluated separately for each signal.

Obtain `TracerProvider`, `MeterProvider`, and `ContextManager` from the same configured
otel4s instance. Configure exporters, readers, resources, sampling, and views there.

```scala mdoc:silent
import cats.effect.IO
import fs2.kafka.{ConsumerRecord, KafkaConsumer}
import fs2.kafka.otel4s.KafkaTelemetry
import fs2.kafka.otel4s.metrics.KafkaMetrics
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

val metricsConfig = KafkaMetrics.Config.default[IO](error => IO.println(s"Telemetry recording failed: $error"))
  .withDestinationNames(Set("orders"))

// Optional partition detail; topic names alone do not enable it.
val partitionMetricsConfig = metricsConfig.withPartitionIds(true)

val telemetryConfig = KafkaTelemetry.Config.default(metricsConfig)
  .withServerAddress("kafka.internal", Some(9092))

def consume(consumer: KafkaConsumer[IO, String, String])(
    implicit tp: TracerProvider[IO], mp: MeterProvider[IO], cm: ContextManager[IO]
): IO[Nothing] =
  KafkaTelemetry.create[IO](telemetryConfig)
    .flatMap(_.consumer(consumer).consumeRecord(record => IO.println(record.value)))
```

`KafkaMetrics.Config.default[IO](reportError)` requires an effectful diagnostic sink.
Use `withErrorReporter` to replace it. `KafkaTelemetry.Config.default(metricsConfig)`
enables tracing and metrics. `withoutTracing` and `withoutMetrics`
disable signals independently; disabled providers are not initialized. This factory
still requires both provider capabilities and key rendering evidence statically.
Use the standalone factories if those capabilities are unavailable.
Common server configuration replaces the constant endpoint on each enabled signal,
including clearing a previously configured port. Per-operation trace attributes retain
their usual precedence over constant attributes.
Trace span suppression and custom attributes do not disable or label metrics.

`InstrumentedKafkaProducer` extends `TracedKafkaProducer`, so it works with
existing producer APIs and `KafkaProducer.pipe`, and exposes `spans` and
`injectHeaders`. Rebind serializers with
`tracedWithSerializers` to retain both signals and the new key type's evidence.
The inherited `withSerializers` override is deprecated: it retains both signals
but omits derived `kafka.message.key` attributes after rebinding. Its `underlying`
client exposes raw operations without added telemetry.

When tracing is disabled, `injectHeaders` and `spans` are no-op tracing helpers;
normal producer operations still record enabled metrics. For caller-owned send
boundaries that must observe metrics independently of tracing, use `producerTelemetry`.

```scala mdoc:silent
import fs2.kafka.{KafkaProducer, Serializer}

def configuredProducer(
    telemetry: KafkaTelemetry[IO],
    raw: KafkaProducer.WithSettings[IO, String, String]
): KafkaProducer.WithSettings[IO, Int, String] =
  telemetry.producer(raw).tracedWithSerializers(
    Serializer[IO, Int],
    Serializer[IO, String]
  )
```

`InstrumentedKafkaConsumer` exposes managed `consumeRecord`, `consumeChunk`, and `records`
operations plus explicit `process`, `processBatch`, `receive`, and `commitOffsets`
primitives. Managed consumption records delivery, ends receive, processes, and
commits after success. Primitive processing does not invent delivery or commits.
Do not wrap the same delivery in another `receive` call.

## Stream and producer syntax

Use `fs2.kafka.otel4s.metrics.syntax._` for `.withMetrics(...)`, or
`fs2.kafka.otel4s.syntax._` for `.instrumented(...)`. Both bind raw producers,
streams of raw producers, and streams of raw consumers. Pass a reusable factory
or its configuration; configuration overloads create one factory per stream
evaluation. Metrics binding requires no tracer, context manager, or key renderer.

| Operation on a stream of bound consumers | Metrics syntax | Combined syntax |
| --- | --- | --- |
| Process chunks and commit | `consumeChunkMetered(f)` | `consumeChunkInstrumented(f)` |
| Process records and commit | `consumeRecordMetered(f)` | `consumeRecordInstrumented(f)` |
| Emit callback results without committing | `recordsMetered(f)` | `recordsInstrumented(f)` |

These methods delegate to the bound handle and preserve its configured signals.
The suffix distinguishes them from upstream consumption methods. All syntax
imports can coexist with `fs2.kafka.otel4s.trace.syntax._`.

```scala mdoc:silent
import fs2.Stream
import fs2.kafka.otel4s.syntax._
import fs2.kafka.otel4s.metrics.syntax._

def consumeStreamWithTelemetry(consumers: Stream[IO, KafkaConsumer[IO, String, String]])(
    implicit tp: TracerProvider[IO], mp: MeterProvider[IO], cm: ContextManager[IO]
): IO[Nothing] =
  consumers.instrumented(telemetryConfig)
    .consumeRecordInstrumented(record => IO.println(record.value))

def consumeStreamWithMetrics(consumers: Stream[IO, KafkaConsumer[IO, String, String]])(
    implicit mp: MeterProvider[IO]
): IO[Nothing] =
  consumers.withMetrics(metricsConfig)
    .consumeRecordMetered(record => IO.println(record.value))

def producerWithTelemetry(
    producer: KafkaProducer.WithSettings[IO, String, String],
    telemetry: KafkaTelemetry[IO]
) = producer.instrumented(telemetry)

def producerWithMetrics(
    producer: KafkaProducer.WithSettings[IO, String, String],
    metrics: KafkaMetrics[IO]
) = producer.withMetrics(metrics)
```

## Caller-owned operations

The low-level handles do not need a Kafka client. Use `producerTelemetry(metadata)`
and `consumerTelemetry(metadata)` when an application owns the send, receive,
processing, or commit effects. Metadata must describe the client that produced the
records or offsets. Reuse handles rather than creating instruments per record.

```scala mdoc:silent
import fs2.kafka.{ProducerRecords, ProducerResult}
import fs2.kafka.otel4s.trace.{ConsumerMetadata, ProducerMetadata}

// The callback must publish the prepared records it receives, including trace headers.
def publishWithTelemetry(
    telemetry: KafkaTelemetry[IO],
    records: ProducerRecords[String, String],
    send: ProducerRecords[String, String] => IO[IO[ProducerResult[String, String]]]
): IO[ProducerResult[String, String]] = {
  val operations = telemetry.producerTelemetry(
    ProducerMetadata.Provider.constant[IO](ProducerMetadata(Some("orders-publisher")))
  )
  operations.produce(records)(send).flatten
}

def processWithTelemetry(
    telemetry: KafkaTelemetry[IO],
    record: ConsumerRecord[String, String]
): IO[Unit] = {
  val operations = telemetry.consumerTelemetry(
    ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(Some("orders-reader"), Some("orders-workers")))
  )
  operations.process(record)(IO.println(record.value))
}
```

For an explicit operation that needs only one signal, use the same factory's
`producerSpans(metadata)` / `consumerSpans(metadata)` or
`producerMetrics` / `consumerMetrics(groupId)` accessors. These respect the existing
signal configuration and emit only the selected signal. Metrics operations do not
inject headers or require a key renderer. Disabled accessors still run the supplied
effects, without telemetry.

```scala mdoc:silent
def processWithMetricsOnly(
    telemetry: KafkaTelemetry[IO],
    record: ConsumerRecord[String, String]
): IO[Unit] =
  telemetry.consumerMetrics(Some("orders-workers"))
    .process(record)(IO.println(record.value))

def processWithTracingOnly(
    telemetry: KafkaTelemetry[IO],
    record: ConsumerRecord[String, String]
): IO[Unit] =
  telemetry.consumerSpans(
    ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(Some("orders-reader"), Some("orders-workers")))
  ).process(record)(IO.println(record.value))
```

`ProducerTelemetry` exposes `produce` and the explicit `recordSendAttempt` hook.
`produce` counts records after successful outer submission, without awaiting acknowledgment;
failed/canceled submissions omit unknown partial sends. The explicit hook is additive,
so do not use it to recount those records. See [sent-message counts](../reference/metrics.md#sent-message-counts)
for the counting and error-attribution limitations.
`ConsumerTelemetry` exposes `process` (plain or committable record), `processBatch`,
`receive`, `receiveCommittable`, and `commitOffsets`. These primitives instrument the
supplied effects; they do not automatically send, process, or commit messages. High-level
`producer(raw)` and `consumer(raw)` bindings use the same low-level operations and
shared completion owner. Do not layer standalone tracing and metrics wrappers around them.

## Metrics alone

This path requires neither tracing, a context manager, nor `KafkaMessageKey`.

```scala mdoc:silent

def processOnly(record: ConsumerRecord[String, String])(
    implicit mp: MeterProvider[IO]
): IO[Unit] =
  KafkaMetrics.create[IO](metricsConfig .withErrorReporter(error => IO.println(s"Telemetry recording failed: $error")))
    .flatMap(_.consumerMetrics(Some("orders-workers")).process(record)(IO.println(record.value)))
```

`metrics.producerMetrics: ProducerMetrics[IO]` provides `produce` and
`recordSendAttempt`. `metrics.consumerMetrics(groupId): ConsumerMetrics[IO]` provides
`process`, `processBatch`, `receive`, `receiveCommittable`, and `commitOffsets`; the
group is bound once. Producer metrics need no client identity: endpoint and destination
policies come from factory configuration. These handles require no tracing metadata
provider or key renderer. They instrument caller-owned effects just like the combined
low-level handles.

The metrics factory also binds clients directly, with no tracing capabilities or key
rendering evidence:

```scala mdoc:silent

def consumeMetricsOnly(consumer: KafkaConsumer[IO, String, String])(
    implicit mp: MeterProvider[IO]
): IO[Nothing] =
  KafkaMetrics.create[IO](metricsConfig .withErrorReporter(error => IO.println(s"Telemetry recording failed: $error")))
    .flatMap(_.consumer(consumer).consumeRecord(record => IO.println(record.value)))
```

`metrics.producer(raw)` returns a `KafkaProducer.WithSettings` and retains metrics
through serializer rebinding and transactions. `metrics.consumer(raw)` exposes the
same consumer operation handle as the combined facade. Create and reuse the metrics
handle rather than allocating instruments per record. Bind each producer once: binding
a known library-instrumented producer again is rejected. Use the original raw client
and the combined facade for both signals. Existing `KafkaTracer.create` and `.traced(config)`
remain the tracing-only entry points. See [metric semantics](../reference/metrics.md)
for boundaries, dimensions, and limitations.
