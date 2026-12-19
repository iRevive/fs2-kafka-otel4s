# fs2-kafka-otel4s

[![fs2-kafka-otel4s-trace Scala version support](https://index.scala-lang.org/irevive/fs2-kafka-otel4s/fs2-kafka-otel4s-trace/latest.svg)](https://index.scala-lang.org/irevive/fs2-kafka-otel4s/fs2-kafka-otel4s-trace)

OpenTelemetry tracing and metrics for [fs2-kafka](https://github.com/typelevel/fs2-kafka), using [otel4s](https://github.com/typelevel/otel4s).

Choose the module for the signals you need:

- `fs2-kafka-otel4s-trace`: tracing through `KafkaTracer`.
- `fs2-kafka-otel4s-metrics`: message counts and processing, send, and commit durations through `KafkaMetrics`,
  without a tracer. See the [metrics guide](docs/getting-started/metrics.md).
- `fs2-kafka-otel4s`: tracing and metrics through `KafkaTelemetry`, sharing one operation lifecycle with
  independent configuration. See the [combined telemetry guide](docs/getting-started/telemetry.md).

## Quick start

### Tracing

Add the tracing module, replacing `<version>` with the version you use:

```scala
libraryDependencies += "io.github.irevive" %% "fs2-kafka-otel4s-trace" % "<version>"
```

Use your normal fs2-kafka consumer settings, including deserializers, bootstrap servers, and a consumer group ID.
With Kafka running and an `orders` topic available:

```scala
import cats.effect.IO
import fs2.kafka.{ConsumerSettings, KafkaConsumer}
import fs2.kafka.KafkaConsumer._
import fs2.kafka.otel4s.trace.KafkaTracer
import fs2.kafka.otel4s.trace.syntax._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.trace.TracerProvider

def consumeOrders(
    settings: ConsumerSettings[IO, String, String]
)(implicit contextManager: ContextManager[IO], provider: TracerProvider[IO]): IO[Nothing] =
  KafkaConsumer
    .stream[IO, String, String](settings)
    .subscribeTo("orders")
    .traced(KafkaTracer.Config.default)
    .consumeRecordTraced(record => IO.println(record.value))
```

Get `TracerProvider[IO]` and `ContextManager[IO]` from the same configured otel4s instance.

`consumeRecordTraced` commits each consumed chunk after all its record handlers succeed. A failed or canceled
handler skips that commit. The consumer runs until it fails or is canceled.

Consumer receive and process spans start independent traces and link to recognized incoming message contexts.
Your tracing backend must support span links to display these connections.

### Metrics

Add the metrics module:

```scala
libraryDependencies += "io.github.irevive" %% "fs2-kafka-otel4s-metrics" % "<version>"
```

Use the metrics syntax to count deliveries and measure processing and commits:

```scala
import cats.effect.IO
import fs2.kafka.{ConsumerSettings, KafkaConsumer}
import fs2.kafka.KafkaConsumer._
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.metrics.syntax._
import org.typelevel.otel4s.metrics.MeterProvider

def consumeOrders(
    settings: ConsumerSettings[IO, String, String]
)(implicit provider: MeterProvider[IO]): IO[Nothing] =
  KafkaConsumer
    .stream[IO, String, String](settings)
    .subscribeTo("orders")
    .withMetrics(KafkaMetrics.Config.default)
    .consumeRecordMetered(record => IO.println(record.value))
```

Supply a configured `MeterProvider[IO]`; no tracer is required. Destination names and partition IDs are omitted
by default. See the [metrics guide](docs/getting-started/metrics.md) for configuration and producer examples.

### Tracing and metrics together

Add the combined module, which includes tracing and metrics:

```scala
libraryDependencies += "io.github.irevive" %% "fs2-kafka-otel4s" % "<version>"
```

```scala
import cats.effect.IO
import fs2.kafka.{ConsumerSettings, KafkaConsumer}
import fs2.kafka.KafkaConsumer._
import fs2.kafka.otel4s.KafkaTelemetry
import fs2.kafka.otel4s.syntax._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

def consumeOrders(
    settings: ConsumerSettings[IO, String, String]
)(implicit
    contextManager: ContextManager[IO],
    tracerProvider: TracerProvider[IO],
    meterProvider: MeterProvider[IO]
): IO[Nothing] =
  KafkaConsumer
    .stream[IO, String, String](settings)
    .subscribeTo("orders")
    .instrumented(KafkaTelemetry.Config.default)
    .consumeRecordInstrumented(record => IO.println(record.value))
```

Get both providers and the context manager from the same configured otel4s instance. `KafkaTelemetry` observes
both signals through one operation lifecycle. See the [combined guide](docs/getting-started/telemetry.md) for
independent tracing and metrics configuration.

This README describes the current branch. Check the documentation for the version you depend on when using a release.

## Documentation

See the [documentation site](https://irevive.github.io/fs2-kafka-otel4s/) for setup, examples, and API details.
Use the interactive guides to inspect [consumer spans](https://irevive.github.io/fs2-kafka-otel4s/interactive-guides/consumer-tracing.html)
and [producer spans](https://irevive.github.io/fs2-kafka-otel4s/interactive-guides/producer-tracing.html).
