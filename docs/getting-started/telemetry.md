# Tracing and metrics together

Add the combined artifact to use both signals:

```scala
libraryDependencies += "io.github.irevive" %% "fs2-kafka-otel4s" % "<version>"
```

It includes the tracing and metrics artifacts transitively. Use
`fs2-kafka-otel4s-trace` or `fs2-kafka-otel4s-metrics` when only one signal is needed.

## Configure both signals

`KafkaTelemetry` binds one operation owner to each client. Tracing and measurement
policies remain independent. Obtain `TracerProvider`, `MeterProvider`, and
`ContextManager` from the same configured telemetry instance so measurements run
in the operation's trace scope. Backend configuration owns exporters, readers,
sampling, and exemplar support.

```scala mdoc:compile-only
import cats.effect.IO
import fs2.kafka._
import fs2.kafka.otel4s.KafkaTelemetry
import fs2.kafka.otel4s.metrics.{KafkaMetrics, Measurement}
import fs2.kafka.otel4s.trace.KafkaTracer
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

val config = KafkaTelemetry.Config.default
  .withTracing(KafkaTracer.Config.default.withoutReceiveSpans)
  .withMetrics(
    KafkaMetrics.Config.default
      .withDestinationNames(Set("orders"))
      .modifyMeasurementSetup { (ctx, setup) =>
        if (ctx.measurement == Measurement.SendAttempt) None else setup
      }
  )
  .withBootstrapServers("kafka-1:9092,kafka-2:9092")

def telemetry(implicit
    tp: TracerProvider[IO],
    mp: MeterProvider[IO],
    cm: ContextManager[IO]
): IO[KafkaTelemetry[IO]] = KafkaTelemetry.create[IO](config)

def bindProducer(
    factory: KafkaTelemetry[IO],
    raw: KafkaProducer.WithSettings[IO, String, String]
) = factory.producer(raw)

def bindConsumer(factory: KafkaTelemetry[IO], raw: KafkaConsumer[IO, String, String]) =
  factory.consumer(raw)
```

`withServerAddress` and `withBootstrapServers` supply a common logical endpoint to
both enabled signals, overriding their individual endpoint settings. They do not
configure Kafka connectivity; set bootstrap servers on the fs2-kafka client settings
as usual.

Create clients with the standard fs2-kafka resources, then bind them once:

```scala mdoc:compile-only
import cats.effect.{IO, Resource}
import fs2.kafka._
import fs2.kafka.otel4s.KafkaTelemetry
import fs2.kafka.otel4s.{InstrumentedKafkaConsumer, InstrumentedKafkaProducer}

def producerResource(
    factory: KafkaTelemetry[IO],
    settings: ProducerSettings[IO, String, String]
): Resource[IO, InstrumentedKafkaProducer[IO, String, String]] =
  KafkaProducer.resource(settings).map(factory.producer(_))

def consumerResource(
    factory: KafkaTelemetry[IO],
    settings: ConsumerSettings[IO, String, String]
): Resource[IO, InstrumentedKafkaConsumer[IO, String, String]] =
  KafkaConsumer.resource(settings).map(factory.consumer(_))
```

Bind the original client once. The combined handle composes signal observers
through the shared lifecycle. Its `underlying` client bypasses instrumentation.

## Stream syntax

```scala mdoc:compile-only
import cats.effect.IO
import fs2.kafka._
import fs2.kafka.otel4s.KafkaTelemetry
import fs2.Stream
import fs2.kafka.otel4s.syntax._

def consume(factory: KafkaTelemetry[IO], raw: KafkaConsumer[IO, String, String]): IO[Nothing] =
  Stream.emit(raw).covary[IO]
    .instrumented(factory)
    .consumeRecordInstrumented(record => IO.println(record.value))

def send(factory: KafkaTelemetry[IO], raw: KafkaProducer.WithSettings[IO, String, String]) =
  raw.instrumented(factory)
    .produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))
    .flatten
```

`consumeRecordInstrumented` counts delivery before invoking handlers, observes each
record's processing, and commits the chunk only after every handler succeeds.
`consumeChunkInstrumented` observes one processing operation per chunk.
`recordsInstrumented` emits handler results without adding commits. Receive spans
finish before managed handlers start; they do not measure Java poll latency.

## Low-level operations

Use a client-free handle when your code already owns processing, batching, or sending.

```scala mdoc:compile-only
import cats.effect.IO
import fs2.kafka._
import fs2.kafka.otel4s.KafkaTelemetry
import fs2.kafka.otel4s.syntax._
import fs2.kafka.otel4s.trace.{ConsumerMetadata, ProducerMetadata}
import scala.concurrent.duration._

def process(factory: KafkaTelemetry[IO], record: ConsumerRecord[String, String]) =
  factory.consumerTelemetry(
    ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("workers")))
  ).process(record)(IO.println(record.value))

def commits(factory: KafkaTelemetry[IO]) =
  factory.consumerTelemetry(
    ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("workers")))
  ).commitBatchWithin(100, 1.second)

def publish(factory: KafkaTelemetry[IO], raw: KafkaProducer.WithSettings[IO, String, String]) =
  factory.producerTelemetry(ProducerMetadata.Provider.fromProducer(raw))
    .produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))(raw.produce)
    .flatten
```

Supply metadata from the consumer or producer that owns the operation. Producer
callbacks must send the prepared records supplied to them to retain propagation.
The factory also exposes tracing-only `consumerSpans` / `producerSpans` and
metrics-only `consumerMetrics` / `producerMetrics` handles. Each explicit handle
selects its own signal; using it alongside combined instrumentation for the same
operation would count or trace that operation again.

## Timing, outcomes, and signal selection

- Both observers share a captured start and terminal outcome. Processing, commit,
  and logical send metrics use monotonic elapsed time. Spans use wall-clock start
  and end timestamps, so wall-clock corrections can make their durations differ.
- Metric recording occurs within the operation's trace scope, before the span ends.
  Exemplar capture depends on the configured backend.
- Default errors and cancellation use the same classification for both signals.
  Custom span finalizers can deliberately change trace status or presentation;
  they do not change the business outcome used by metrics.
- Successful producer submission counts messages immediately. The send span and
  histogram finish at the first terminal evaluation of the returned await effect.
  Repeated or concurrent awaits still execute the original effect but finalize
  telemetry once. Abandoned awaits leave the span and histogram unfinished.
- An offset or transaction completion failure after a successful send does not
  rewrite that send's span or duration as failed.
- `withoutTracing` disables spans and propagation. `withoutMetrics` disables
  measurements. Disabled providers are not initialized, although this combined
  factory requires both provider capabilities. Standalone factories require only
  their own provider capabilities.
- A span setup returning `None`, or an always-off sampler, does not suppress metrics.
  Measurement setup suppression does not disable tracing or propagation. The
  measurement policy still resolves metadata and tracks durations before deciding
  whether to record.

See the [metrics reference](../reference/metrics.md) for destination cardinality,
submission count limitations, the explicit per-record send-attempt hook, and
unsupported poll timing and native Kafka statistics.
