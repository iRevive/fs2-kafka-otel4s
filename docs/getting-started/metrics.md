# Metrics

Add the `fs2-kafka-otel4s-metrics` artifact using the same version as the other modules.
Create a `KafkaMetrics` factory from an implicit `MeterProvider` and reuse it across clients.
Configure the provider's readers, exporters, resource, and histogram views in otel4s.

```scala mdoc:silent
import cats.effect.IO
import fs2.{Pipe, Stream}
import fs2.kafka.{CommittableOffset, ConsumerRecord, KafkaConsumer, KafkaProducer, ProducerRecord, ProducerRecords, ProducerResult}
import fs2.kafka.otel4s.InstrumentedKafkaConsumer
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.metrics.syntax._
import org.typelevel.otel4s.metrics.MeterProvider

val metricsConfig = KafkaMetrics.Config.default
  .withDestinationNames(Set("orders"))
  .withBootstrapServers("kafka-1:9092,kafka-2:9092")

def send(raw: KafkaProducer.WithSettings[IO, String, String])(
    implicit meterProvider: MeterProvider[IO]
): IO[ProducerResult[String, String]] =
  KafkaMetrics.create[IO](metricsConfig).flatMap { metrics =>
    raw.withMetrics(metrics)
      .produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))
      .flatten
  }

def consume(raw: KafkaConsumer[IO, String, String])(
    implicit meterProvider: MeterProvider[IO]
): IO[Nothing] =
  KafkaMetrics.resource[IO](metricsConfig).use { metrics =>
    metrics.consumer(raw).consumeRecord(record => IO.println(record.value))
  }

def meteredStream(raw: Stream[IO, KafkaConsumer[IO, String, String]])(
    implicit meterProvider: MeterProvider[IO]
): Stream[IO, InstrumentedKafkaConsumer[IO, String, String]] =
  raw.withMetrics(metricsConfig)
```

Factory creation requires `Temporal[F]` and `MeterProvider[F]`. Metric operations
support arbitrary key types without a key renderer or tracing capabilities.

Concrete topic names and partition IDs are omitted by default. Opt into bounded
topic names with `withDestinationNames`. Enable uniquely known partitions separately
with `withPartitionIds`. Use a template for topic families with many concrete names.

```scala mdoc:silent
val partitionMetricsConfig = metricsConfig.withPartitionIds
val destinationOnlyConfig = partitionMetricsConfig.withoutPartitionIds

val templateConfig = KafkaMetrics.Config.default
  .withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}")))

val processOnlyConfig = metricsConfig
  .withoutSends
  .withoutSentCounts
  .withoutCommits
  .withoutDeliveryCounts
```

`withoutSends` disables send duration independently of `withoutSentCounts`.
Templates suppress concrete destination and partition labels. Supply deterministic,
non-throwing mapping functions. Disabled measurements skip their destination mapping.

## Selective measurements

Use `modifyMeasurementSetup` to retain the current dimension policy while selecting
which measurements to record or changing their dimensions. Returning `None` suppresses
the measurement; returning a setup whose destination mapping yields `None` only omits
the destination label.

```scala mdoc:silent
import fs2.kafka.otel4s.metrics.{Measurement, MeasurementSetup}

val selectiveConfig = metricsConfig.modifyMeasurementSetup { (ctx, setup) =>
  if (ctx.destinations.exists(_.topic == "healthchecks")) None
  else ctx.measurement match {
    case Measurement.ProcessDuration => setup.map(_.withConsumerGroup(false))
    case _ => setup
  }
}

val replacementConfig = KafkaMetrics.Config.default.withMeasurementSetup { ctx =>
  ctx.measurement match {
    case Measurement.ProcessDuration =>
      Some(MeasurementSetup.default.withDestinationNames(Set("orders")))
    case _ => None
  }
}
```

`withMeasurementSetup` replaces previous setup hooks, modifiers, and destination or
partition settings. `modifyMeasurementSetup` wraps the current policy, including its
`None` results. Destination and partition helpers transform retained setups in call
order. The `without…` helpers are policy modifiers too: a later replacement or
modifier can restore measurements they suppressed.

Hooks run at duration completion or count recording. A duration covers the complete
operation, so a multi-topic duration is kept or dropped as a whole. Submission and
delivery counts are selected per input destination bucket. Send duration contexts use
acknowledgment coordinates when available; submission counts use input coordinates.
Supply deterministic, non-throwing hooks. Empty operations skip hooks. Suppressed
measurements still resolve metadata and run the policy; durations still incur timing
and completion handling. Rejected setups skip dimension mapping and metric writes.
See the [reference](../reference/metrics.md#measurement-policy)
for the complete recording contract.

## Explicit operations

Use the low-level handles when your application owns the send, handler, or commit effect.
Each call evaluates its supplied business effect once. Send retains fs2-kafka's
separate submission and acknowledgment effects.

```scala mdoc:silent
def process(metrics: KafkaMetrics[IO], record: ConsumerRecord[String, String]): IO[Unit] =
  metrics.consumerMetrics(Some("workers")).process(record)(IO.println(record.value))

def commitBatches(metrics: KafkaMetrics[IO]): Pipe[IO, CommittableOffset[IO], Unit] = {
  import scala.concurrent.duration._
  metrics.consumerMetrics(Some("workers")).commitBatchWithin(100, 1.second)
}
```

Managed consumption counts delivery, processes each chunk or record, and commits
after successful processing. Explicit `process` and `commitOffsets` calls do not
count delivery. Use `receive` once at an application delivery boundary. For
`recordsMetered`, supply a downstream commit pipe when commits are required.

See the [metric reference](../reference/metrics.md) for recording boundaries and dimensions.
