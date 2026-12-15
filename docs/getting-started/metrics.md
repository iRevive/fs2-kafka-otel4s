# Metrics

The metrics module records OpenTelemetry metrics for fs2-kafka producers and consumers. It is separate from the
trace module, so you can use either one, or both:

```scala
libraryDependencies += "io.github.irevive" %% "fs2-kafka-otel4s-metrics" % "@VERSION@"
```

It records two kinds of metrics:

- [Messaging metrics](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-metrics/) from the semantic
  conventions, measured around producer and consumer operations.
- Kafka's own client metrics, such as consumer lag or request latency, forwarded from the Kafka client.

Create a `KafkaMetrics` from a `MeterProvider`. It uses the `fs2.kafka` instrumentation scope.

```scala mdoc:silent
import cats.effect.{IO, Resource}
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.trace.KafkaTracer
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

val metricsConfig: KafkaMetrics.Config =
  KafkaMetrics.Config.default.withBootstrapServers("localhost:9092")
```

| Option | Use it to |
| --- | --- |
| `withBootstrapServers(bootstrapServers)` | Use the first bootstrap server for `server.address` and, when present, `server.port` |
| `withServerAddress(host, port)` | Add explicit broker endpoint attributes |
| `withConstAttributes`, `addConstAttributes` | Add attributes to messaging metrics |

Use `KafkaMetrics.noop` to keep the wrappers but record nothing.

## Producers

`metrics.producer(producer)` returns a `KafkaProducer.WithSettings`, so it composes with the tracer. Transactional
`produceTransactionally` and `produceAndCommitTransactionally` are metered too.

```scala mdoc:silent
val producerSettings: ProducerSettings[IO, String, String] =
  ProducerSettings[IO, String, String]
    .withBootstrapServers("localhost:9092")
    .withClientId("orders-producer")

def sendOrder(implicit
    meterProvider: MeterProvider[IO],
    tracerProvider: TracerProvider[IO],
    contextManager: ContextManager[IO]
): IO[ProducerResult[String, String]] =
  (for {
    metrics <- KafkaMetrics.resource[IO](metricsConfig)
    tracer <- KafkaTracer.resource[IO](KafkaTracer.Config.default)
    clientMetrics <- metrics.clientMetrics
    producer <- KafkaProducer.resource(clientMetrics.producerSettings(producerSettings))
  } yield tracer.producer(metrics.producer(producer))).use { producer =>
    producer.produce(ProducerRecords.one(ProducerRecord("orders", "order-1", "created"))).flatten
  }
```

Evaluate both stages with `.produce(records).flatten`. The send duration ends when Kafka acknowledges the records.

## Consumers

`metrics.consumer(consumer)` returns a `MeteredKafkaConsumer`, which is a `KafkaConsumer`. It counts delivered
records and measures offset commits without changes to your code. Wrap processing with `process` or `processBatch`
to measure `messaging.process.duration`.

```scala mdoc:silent
val consumerSettings: ConsumerSettings[IO, String, String] =
  ConsumerSettings[IO, String, String]
    .withBootstrapServers("localhost:9092")
    .withClientId("orders-consumer")
    .withGroupId("orders-group")

def consumeOrders(implicit
    meterProvider: MeterProvider[IO],
    tracerProvider: TracerProvider[IO],
    contextManager: ContextManager[IO]
): IO[Nothing] =
  (for {
    metrics <- KafkaMetrics.resource[IO](metricsConfig)
    tracer <- KafkaTracer.resource[IO](KafkaTracer.Config.default)
    clientMetrics <- metrics.clientMetrics
    consumer <- KafkaConsumer.resource(clientMetrics.consumerSettings(consumerSettings))
    _ <- Resource.eval(consumer.subscribeTo("orders"))
    metered = metrics.consumer(consumer)
  } yield (metered, tracer.consumer(metered))).use { case (metered, traced) =>
    traced.consumeChunkTraced { chunk =>
      metered.processBatch(chunk)(IO.println(s"Orders: ${chunk.size}").as(CommitNow))
    }
  }
```

The traced helpers consume from the metered consumer, so one handler gets spans and metrics. Use
`metered.process(record)(...)` to measure each record instead of the chunk.

## Messaging metrics

| Metric | Producer | Consumer |
| --- | --- | --- |
| `messaging.client.operation.duration` (s) | `send`, until acknowledgement | `commit` (`settle`) |
| `messaging.client.sent.messages` | per destination and partition | |
| `messaging.client.consumed.messages` | | per received chunk, destination and partition |
| `messaging.process.duration` (s) | | around `process` / `processBatch` |

All measurements have `messaging.system.name=kafka` and `messaging.operation.name`. The client operation duration
also has `messaging.operation.type`. Consumer measurements have `messaging.consumer.group.name` when a group is set.
`messaging.destination.name` and `messaging.destination.partition.id` are set only when one topic or partition
applies. Failures add `error.type`. Durations use the bucket boundaries advised by the semantic conventions.

Message keys, offsets, and client ids are never attributes, to keep cardinality low.

The module does not record a `receive` duration: fs2-kafka polls Kafka in the background, so the time to deliver a
chunk is not a client operation the module can measure. Producer and consumer client metrics below include the
fetch and request latencies that Kafka measures itself.

## Kafka client metrics

`metrics.clientMetrics` forwards the metrics of Kafka clients created with its `consumerSettings` or
`producerSettings`. The instruments have the same names, types, and attributes as the OpenTelemetry Java
`kafka-clients` instrumentation, for example `kafka.consumer.records_consumed_total`,
`kafka.consumer.records_lag`, `kafka.producer.record_send_total`, or `kafka.producer.request_latency_avg`. Dashboards
built for that instrumentation keep working.

Kafka creates its metrics reporter from string properties, so the settings helpers add `metric.reporters` and an id
that binds the reporter to the `clientMetrics` resource. Acquire `clientMetrics` before the clients and release it
after them, as in the examples above.
