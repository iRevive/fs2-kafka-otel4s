/*
 * Copyright 2026 Typelevel
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package fs2.kafka.otel4s.metrics

import fs2.kafka.otel4s.internal.StubKafkaProducer
import fs2.kafka.otel4s.internal.TestTemporal
import cats.effect.{IO, Ref}
import fs2.Chunk
import fs2.kafka._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.RecordMetadata
import fs2.kafka.otel4s.internal.StubKafkaConsumer
import fs2.kafka.otel4s.KafkaTelemetryTestSupport
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}
import scala.concurrent.duration._

final class KafkaMetricsClientSuite extends KafkaTelemetryTestSupport {
  final class OpaqueKey(val value: String)
  final class ReboundKey(val value: Int)

  private val named = KafkaMetrics.Config.default.withDestinationNames(Set("orders"))
  private val destination = Attributes(Attribute("messaging.destination.name", "orders"))
  test("topic names omit partitions by default") { partitionPolicy(named, destination) }
  test("partition IDs can be enabled") {
    partitionPolicy(named.withPartitionIds, destination + Attribute("messaging.destination.partition.id", "0"))
  }
  test("partition IDs can be disabled again") {
    partitionPolicy(named.withPartitionIds.withoutPartitionIds, destination)
  }
  test("templates suppress concrete topic names and partitions") {
    partitionPolicy(
      KafkaMetrics.Config.default.withPartitionIds
        .withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}"))),
      Attributes(Attribute("messaging.destination.template", "orders-{tenant}"))
    )
  }
  test("unnamed topics omit partitions even when enabled") {
    partitionPolicy(KafkaMetrics.Config.default.withPartitionIds, Attributes.empty)
  }

  private def partitionPolicy(config: KafkaMetrics.Config, dimensions: Attributes): IO[Unit] = {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](config)
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics
          .producer(raw)
          .produce(
            ProducerRecords.one(ProducerRecord("orders", "key", "value").withPartition(0))
          )
          .flatten
        consumer = metrics.consumerMetrics(None)
        record = ConsumerRecord("orders", 0, 1L, "key", "value")
        _ <- consumer.receive(Chunk.singleton(record))(IO.unit)
        _ <- consumer.process(record)(IO.unit)
        _ <- consumer.commitOffsets(
          Map(
            new TopicPartition("orders", 0) ->
              new OffsetAndMetadata(2L)
          )
        )(IO.unit)
        data <- kit.collectMetrics
      } yield {
        val base = dimensions + Attribute("messaging.system.name", "kafka")
        assertMetrics(
          data,
          List(
            MetricExpectation
              .histogram("messaging.client.operation.duration")
              .exactlyPoints(
                PointExpectation.histogram
                  .count(1)
                  .attributesExact(
                    base ++ Attributes(
                      Attribute("messaging.operation.name", "send"),
                      Attribute("messaging.operation.type", "send")
                    )
                  ),
                PointExpectation.histogram
                  .count(1)
                  .attributesExact(
                    base ++ Attributes(
                      Attribute("messaging.operation.name", "commit"),
                      Attribute("messaging.operation.type", "settle")
                    )
                  )
              ),
            MetricExpectation
              .histogram("messaging.process.duration")
              .exactlyPoints(
                PointExpectation.histogram
                  .count(1)
                  .attributesExact(base + Attribute("messaging.operation.name", "process"))
              ),
            MetricExpectation
              .sum[Long]("messaging.client.sent.messages")
              .exactlyPoints(
                PointExpectation.numeric(1L).attributesExact(base + Attribute("messaging.operation.name", "send"))
              ),
            MetricExpectation
              .sum[Long]("messaging.client.consumed.messages")
              .exactlyPoints(
                PointExpectation.numeric(1L).attributesExact(base + Attribute("messaging.operation.name", "poll"))
              )
          ) *
        )
      }
    }
  }

  test("metrics producer binding and serializer rebinding require no key renderer or tracing capabilities") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics
          .create[IO](KafkaMetrics.Config.default.withDestinationNames(Set("orders")))
        raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
        producer = metrics.producer(raw)
        _ <- producer.produce(ProducerRecords.one(ProducerRecord("orders", new OpaqueKey("one"), "value"))).flatten
        rebound = producer.withSerializers(Serializer.asNull[IO, ReboundKey], Serializer.asNull[IO, Int])
        _ <- rebound.produce(ProducerRecords.one(ProducerRecord("orders", new ReboundKey(1), 42))).flatten
        captured <- raw.getCaptured
        completions <- raw.getCompletions
        data <- kit.collectMetrics
      } yield {
        assertEquals(captured.size, 1)
        assertEquals(completions, 2)
        assert(captured.forall(_.headers.toChain.isEmpty))
        assertMetrics(
          data,
          List(
            MetricExpectation
              .histogram("messaging.client.operation.duration")
              .exactlyPoints(
                PointExpectation.histogram
                  .count(2)
                  .attributesExact(
                    Attributes(
                      Attribute("messaging.system.name", "kafka"),
                      Attribute("messaging.operation.name", "send"),
                      Attribute("messaging.operation.type", "send"),
                      Attribute("messaging.destination.name", "orders")
                    )
                  )
              )
          ) *
        )
      }
    }
  }

  test("metrics consumer counts delivery and handles success before deciding to commit") { consumerOutcome("success") }

  test("metrics consumer counts delivery and handles error before deciding to commit") { consumerOutcome("error") }

  test("metrics consumer counts delivery and handles cancel before deciding to commit") { consumerOutcome("cancel") }

  private def consumerOutcome(outcome: String): IO[Unit] = {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        now <- Ref.of[IO, FiniteDuration](10.seconds)
        temporal = TestTemporal(IO.pure(100.seconds), now.get)
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)(using temporal, mp)
        record = ConsumerRecord("orders", 0, 1L, new OpaqueKey("one"), "value")
        raw = StubKafkaConsumer.streaming(List(StubKafkaConsumer.committableRecord(record)))
        consumer = metrics.consumer(raw)
        fiber <- consumer
          .consumeRecord { _ =>
            now.set(12.seconds) *> (outcome match {
              case "error"  => IO.raiseError[Unit](new IllegalStateException("handler"))
              case "cancel" => IO.canceled *> IO.never[Unit]
              case _        => IO.unit
            })
          }
          .attempt
          .start
        _ <- fiber.join
        data <- kit.collectMetrics
      } yield {
        val base = Attributes(
          Attribute("messaging.system.name", "kafka"),
          Attribute("messaging.consumer.group.name", "consumer-group")
        )
        val error = outcome match {
          case "error"  => Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
          case "cancel" => Attributes(Attribute("error.type", "canceled"))
          case _        => Attributes.empty
        }
        val expected = List(
          MetricExpectation
            .sum[Long]("messaging.client.consumed.messages")
            .unit("{message}")
            .exactlyPoints(
              PointExpectation.numeric(1L).attributesExact(base + Attribute("messaging.operation.name", "poll"))
            ),
          MetricExpectation
            .histogram("messaging.process.duration")
            .unit("s")
            .exactlyPoints(
              PointExpectation.histogram
                .count(1)
                .sum(2.0)
                .attributesExact(base ++ error + Attribute("messaging.operation.name", "process"))
            )
        ) ++ (if (outcome == "success")
                List(
                  MetricExpectation
                    .histogram("messaging.client.operation.duration")
                    .unit("s")
                    .exactlyPoints(
                      PointExpectation.histogram
                        .count(1)
                        .sum(0.0)
                        .attributesExact(
                          base ++ Attributes(
                            Attribute("messaging.operation.name", "commit"),
                            Attribute("messaging.operation.type", "settle")
                          )
                        )
                    )
                )
              else Nil)
        assertMetrics(data, expected *)
      }
    }
  }

  test("low-level consumer handles bind groups and separate delivery, processing and commits") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        first = metrics.consumerMetrics(Some("first"))
        second = metrics.consumerMetrics(Some("second"))
        record = ConsumerRecord("orders", 0, 1L, new OpaqueKey("one"), "value")
        _ <- first
          .receive(Chunk.singleton(record))(IO.raiseError[Unit](new IllegalStateException("delivery")))
          .attempt
        _ <- second.process(record)(IO.unit)
        _ <- second.commitOffsets(
          Map(
            new TopicPartition("orders", 0) ->
              new OffsetAndMetadata(2L)
          )
        )(IO.unit)
        data <- kit.collectMetrics
      } yield {
        def attributes(group: String, operation: String): Attributes = Attributes(
          Attribute("messaging.system.name", "kafka"),
          Attribute("messaging.consumer.group.name", group),
          Attribute("messaging.operation.name", operation)
        )
        assertMetrics(
          data,
          List(
            MetricExpectation
              .sum[Long]("messaging.client.consumed.messages")
              .exactlyPoints(PointExpectation.numeric(1L).attributesExact(attributes("first", "poll"))),
            MetricExpectation
              .histogram("messaging.process.duration")
              .exactlyPoints(PointExpectation.histogram.count(1).attributesExact(attributes("second", "process"))),
            MetricExpectation
              .histogram("messaging.client.operation.duration")
              .exactlyPoints(
                PointExpectation.histogram
                  .count(1)
                  .attributesExact(
                    attributes("second", "commit") +
                      Attribute("messaging.operation.type", "settle")
                  )
              )
          ) *
        )
      }
    }
  }

  test("low-level producer counts successful submissions automatically") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
        operations = metrics.producerMetrics
        _ <- operations
          .produce(ProducerRecords.one(ProducerRecord("orders", new OpaqueKey("one"), "value")))(raw.produce)
          .flatten
        data <- kit.collectMetrics
      } yield assertMetrics(
        data,
        List(
          MetricExpectation
            .histogram("messaging.client.operation.duration")
            .exactlyPoints(
              PointExpectation.histogram
                .count(1)
                .attributesExact(
                  Attributes(
                    Attribute("messaging.system.name", "kafka"),
                    Attribute("messaging.operation.name", "send"),
                    Attribute("messaging.operation.type", "send")
                  )
                )
            ),
          MetricExpectation
            .sum[Long]("messaging.client.sent.messages")
            .exactlyPoints(
              PointExpectation
                .numeric(1L)
                .attributesExact(
                  Attributes(Attribute("messaging.system.name", "kafka"), Attribute("messaging.operation.name", "send"))
                )
            )
        ) *
      )
    }
  }

  test("multi-topic sends retain a common destination template") {
    multiTopicDestinations(
      _ => Some(KafkaMetrics.Destination.Template("orders-{tenant}")),
      Attributes(Attribute("messaging.destination.template", "orders-{tenant}"))
    )
  }

  test("multi-topic sends omit concrete destination names and partitions") {
    multiTopicDestinations(topic => Some(KafkaMetrics.Destination.Name(topic)), Attributes.empty)
  }

  private def multiTopicDestinations(
      mapping: String => Option[KafkaMetrics.Destination],
      expected: Attributes
  ): IO[Unit] =
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config.default.withoutSentCounts.withPartitionIds.withDestinationMapping(mapping)
        )
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics
          .producer(raw)
          .produce(Chunk(ProducerRecord("orders-a", "key", "value"), ProducerRecord("orders-b", "key", "value")))
          .flatten
        data <- kit.collectMetrics
      } yield assertMetrics(
        data,
        MetricExpectation
          .histogram("messaging.client.operation.duration")
          .exactlyPoints(
            PointExpectation.histogram
              .count(1)
              .attributesExact(
                expected ++ Attributes(
                  Attribute("messaging.system.name", "kafka"),
                  Attribute("messaging.operation.name", "send"),
                  Attribute("messaging.operation.type", "send")
                )
              )
          )
      )
    }

  test("disabling all measurements skips dimension mapping and still runs business operations") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        calls <- Ref.of[IO, Int](0)
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config.default
            .withDestinationMapping(_ => throw new AssertionError("disabled mapping"))
            .withoutSends
            .withoutSentCounts
            .withoutProcessing
            .withoutCommits
            .withoutDeliveryCounts
        )
        _ <- metrics.producerMetrics
          .produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))(_ =>
            calls.update(_ + 1).as(IO.pure(Chunk.empty[(ProducerRecord[String, String], RecordMetadata)]))
          )
          .flatten
        _ <- metrics.producerMetrics.recordSendAttempt("orders", Some(0), None)
        consumer = metrics.consumerMetrics(Some("workers"))
        record = ConsumerRecord("orders", 0, 1L, "key", "value")
        _ <- consumer.receive(Chunk.singleton(record))(calls.update(_ + 1))
        _ <- consumer.process(record)(calls.update(_ + 1))
        _ <- consumer
          .commitOffsets(Map(new TopicPartition("orders", 0) -> new OffsetAndMetadata(2L)))(calls.update(_ + 1))
        count <- calls.get
        data <- kit.collectMetrics
      } yield {
        assertEquals(count, 4)
        assertMetrics(data)
      }
    }
  }

  test("unknown acknowledgment partitions are omitted") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      val metadata =
        new RecordMetadata(new TopicPartition("orders", RecordMetadata.UNKNOWN_PARTITION), 42L, 0, -1L, 0, 0)
      for {
        metrics <- KafkaMetrics.create[IO](named.withPartitionIds.withoutSentCounts)
        _ <- metrics
          .producer(StubKafkaProducer.withResultMetadata[String, String](metadata))
          .produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))
          .flatten
        data <- kit.collectMetrics
      } yield assertMetrics(
        data,
        MetricExpectation
          .histogram("messaging.client.operation.duration")
          .exactlyPoints(
            PointExpectation.histogram
              .count(1)
              .attributesExact(
                Attribute("messaging.system.name", "kafka"),
                Attribute("messaging.operation.name", "send"),
                Attribute("messaging.operation.type", "send"),
                Attribute("messaging.destination.name", "orders")
              )
          )
      )
    }
  }

  test("bootstrap servers label metrics with the first broker and its port") {
    endpointLabels(
      KafkaMetrics.Config.default.withBootstrapServers("kafka-1:9092,kafka-2:9093"),
      Attributes(Attribute("server.address", "kafka-1"), Attribute("server.port", 9092L))
    )
  }

  test("a bootstrap host without a port clears a previously configured port") {
    endpointLabels(
      KafkaMetrics.Config.default.withServerAddress("old", Some(9092)).withBootstrapServers("kafka.internal"),
      Attributes(Attribute("server.address", "kafka.internal"))
    )
  }

  test("empty bootstrap servers preserve the configured endpoint") {
    endpointLabels(
      KafkaMetrics.Config.default.withServerAddress("kafka.internal", Some(9092)).withBootstrapServers(""),
      Attributes(Attribute("server.address", "kafka.internal"), Attribute("server.port", 9092L))
    )
  }

  private def endpointLabels(config: KafkaMetrics.Config, endpoint: Attributes): IO[Unit] =
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](config)
        _ <- metrics.producerMetrics.recordSendAttempt("orders", None, None)
        data <- kit.collectMetrics
      } yield assertMetrics(
        data,
        MetricExpectation
          .sum[Long]("messaging.client.sent.messages")
          .exactlyPoints(
            PointExpectation
              .numeric(1L)
              .attributesExact(
                endpoint ++ Attributes(
                  Attribute("messaging.system.name", "kafka"),
                  Attribute("messaging.operation.name", "send")
                )
              )
          )
      )
    }

}
