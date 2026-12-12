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

val metricsConfig = KafkaMetrics.Config.default
  .withDestinationNames(Set("orders"))

val telemetryConfig = KafkaTelemetry.Config.default
  .withMetrics(metricsConfig)
  .withServerAddress("kafka.internal", Some(9092))

def consume(consumer: KafkaConsumer[IO, String, String])(
    implicit tp: TracerProvider[IO], mp: MeterProvider[IO], cm: ContextManager[IO]
): IO[Nothing] =
  KafkaTelemetry.create[IO](telemetryConfig, error => IO.println(s"Telemetry recording failed: $error"))
    .flatMap(_.consumer(consumer).consumeRecord(record => IO.println(record.value)))
```

`Config.default` enables tracing and metrics. `withoutTracing` and `withoutMetrics`
disable signals independently; disabled providers are not initialized. This factory
still requires both provider capabilities and key rendering evidence statically.
Use the standalone factories if those capabilities are unavailable.
Common server configuration overrides the endpoint on each enabled signal.
Trace span suppression and custom attributes do not disable or label metrics.

The producer handle exposes `produce`, `produceTransactionally`, and
`produceAndCommitTransactionally`. Rebind serializers with its `withSerializers`
method to retain both signals and the new key type's evidence. Its `underlying`
client exposes raw operations without added telemetry.

The consumer handle exposes managed `consumeRecord`, `consumeChunk`, and `records`
operations plus explicit `process`, `processBatch`, `receive`, and `commitOffsets`
primitives. Managed consumption records delivery, ends receive, processes, and
commits after success. Primitive processing does not invent delivery or commits.
Do not wrap the same delivery in another `receive` call.

## Metrics alone

This path requires neither tracing, a context manager, nor `KafkaMessageKey`.

```scala mdoc:silent

def processOnly(record: ConsumerRecord[String, String])(
    implicit mp: MeterProvider[IO]
): IO[Unit] =
  KafkaMetrics.create[IO](metricsConfig, error => IO.println(s"Telemetry recording failed: $error"))
    .flatMap(_.process(record, Some("orders-workers"))(IO.println(record.value)))
```

Create and reuse the metrics handle rather than allocating instruments per record.
The metrics module provides explicit operation wrappers; automatic client binding is
provided by the combined facade. Existing `KafkaTracer.create` and `.traced(config)`
remain the tracing-only entry points. See [metric semantics](../reference/metrics.md)
for boundaries, dimensions, and limitations.
