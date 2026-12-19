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

import cats.effect.{IO, Ref}
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.KafkaTelemetryTestSupport
import fs2.kafka.otel4s.internal.StubKafkaProducer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.RecordMetadata
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}

final class MeasurementSetupSuite extends KafkaTelemetryTestSupport {
  private val named = KafkaMetrics.Config.default.withDestinationNames(Set("orders", "healthchecks"))
  private val record = ConsumerRecord("orders", 2, 1L, "key", "value")
  private val input = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
  private val offsets = Map(new TopicPartition("orders", 2) -> new OffsetAndMetadata(2L))

  private def attributes(operation: String, extra: Attribute[?]*): Attributes =
    Attributes(Attribute("messaging.system.name", "kafka"), Attribute("messaging.operation.name", operation)) ++ extra

  private def count(name: String, value: Long, attrs: Attributes): MetricExpectation =
    MetricExpectation.sum[Long](name).exactlyPoints(PointExpectation.numeric(value).attributesExact(attrs))

  private def duration(name: String, attrs: Attributes): MetricExpectation =
    MetricExpectation.histogram(name).exactlyPoints(PointExpectation.histogram.count(1).attributesExact(attrs))

  private def check(config: KafkaMetrics.Config)(run: KafkaMetrics[IO] => IO[Unit])(
      expected: MetricExpectation*
  ): IO[Unit] =
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val provider: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](config)
        _ <- run(metrics)
        data <- kit.collectMetrics
      } yield assertMetrics(data, expected *)
    }

  test("suppressing diagnostic processing preserves delivery, commits, and handler execution") {
    val config = named.modifyMeasurementSetup { (ctx, setup) =>
      if (ctx.measurement == Measurement.ProcessDuration && ctx.consumerGroup.contains("diagnostics")) None
      else setup
    }
    check(config) { metrics =>
      val consumer = metrics.consumerMetrics(Some("diagnostics"))
      for {
        calls <- Ref.of[IO, Int](0)
        _ <- consumer.receive(Chunk.singleton(record))(consumer.process(record)(calls.update(_ + 1)))
        _ <- consumer.commitOffsets(offsets)(calls.update(_ + 1))
        n <- calls.get
      } yield assertEquals(n, 2)
    }(
      count(
        "messaging.client.consumed.messages",
        1L,
        attributes(
          "poll",
          Attribute("messaging.destination.name", "orders"),
          Attribute("messaging.consumer.group.name", "diagnostics")
        )
      ),
      duration(
        "messaging.client.operation.duration",
        attributes(
          "commit",
          Attribute("messaging.destination.name", "orders"),
          Attribute("messaging.consumer.group.name", "diagnostics"),
          Attribute("messaging.operation.type", "settle")
        )
      )
    )
  }

  test("mixed-topic durations are suppressed whole while counts are selected per destination bucket") {
    val config = named.modifyMeasurementSetup { (ctx, setup) =>
      if (ctx.destinations.exists(_.topic == "healthchecks")) None else setup
    }.withPartitionIds
    check(config) { metrics =>
      val consumer = metrics.consumerMetrics(None)
      for {
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics
          .producer(raw)
          .produce(
            Chunk(
              ProducerRecord("orders", "k", "v").withPartition(2),
              ProducerRecord("orders", "k", "v").withPartition(2),
              ProducerRecord("healthchecks", "k", "v").withPartition(0)
            )
          )
          .flatten
        _ <- consumer.receive(Chunk(record, record, ConsumerRecord("healthchecks", 0, 0L, "k", "v")))(IO.unit)
      } yield ()
    }(
      count(
        "messaging.client.sent.messages",
        2L,
        attributes(
          "send",
          Attribute("messaging.destination.name", "orders"),
          Attribute("messaging.destination.partition.id", "2")
        )
      ),
      count(
        "messaging.client.consumed.messages",
        2L,
        attributes(
          "poll",
          Attribute("messaging.destination.name", "orders"),
          Attribute("messaging.destination.partition.id", "2")
        )
      )
    )
  }

  test("replacement discards earlier policies and later modifiers and helpers compose in call order") {
    val config = named
      .modifyMeasurementSetup((_, _) => None)
      .withMeasurementSetup(_ => Some(MeasurementSetup.default.withConsumerGroup(false)))
      .modifyMeasurementSetup((_, setup) => setup.map(_.withDestinationNames(Set("orders"))))
      .modifyMeasurementSetup((_, setup) => setup.map(_.withPartitionIds(true)))
      .withoutPartitionIds
      .withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}")))
      .withServerAddress("kafka.internal", Some(9092))
    check(config)(_.consumerMetrics(Some("workers")).process(record)(IO.unit))(
      duration(
        "messaging.process.duration",
        attributes(
          "process",
          Attribute("messaging.destination.template", "orders-{tenant}"),
          Attribute("server.address", "kafka.internal"),
          Attribute("server.port", 9092L)
        )
      )
    )
  }

  test("a later disable helper suppresses a setup restored by an earlier modifier") {
    val config = KafkaMetrics.Config.default
      .withMeasurementSetup(_ => None)
      .modifyMeasurementSetup((_, setup) => setup.orElse(Some(MeasurementSetup.default)))
      .withoutProcessing
    check(config) { metrics =>
      val consumer = metrics.consumerMetrics(None)
      consumer.receive(Chunk.singleton(record))(consumer.process(record)(IO.unit))
    }(count("messaging.client.consumed.messages", 1L, attributes("poll")))
  }

  test("a later modifier restores processing suppressed by a disable helper") {
    val config = KafkaMetrics.Config.default.withoutProcessing
      .modifyMeasurementSetup((_, setup) => setup.orElse(Some(MeasurementSetup.default)))
    check(config)(_.consumerMetrics(None).process(record)(IO.unit))(
      duration("messaging.process.duration", attributes("process"))
    )
  }

  test("a replacement policy restores every category suppressed by disable helpers") {
    val config = named.withoutProcessing.withoutSends.withoutCommits.withoutDeliveryCounts.withoutSentCounts
      .withMeasurementSetup(_ => Some(MeasurementSetup.default))
    check(config) { metrics =>
      val consumer = metrics.consumerMetrics(None)
      for {
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics.producer(raw).produce(input).flatten
        _ <- metrics.producerMetrics.recordSendAttempt("orders", Some(2), None)
        _ <- consumer.receive(Chunk.singleton(record))(consumer.process(record)(IO.unit))
        _ <- consumer.commitOffsets(offsets)(IO.unit)
      } yield ()
    }(
      count("messaging.client.sent.messages", 2L, attributes("send")),
      count("messaging.client.consumed.messages", 1L, attributes("poll")),
      duration("messaging.process.duration", attributes("process")),
      MetricExpectation
        .histogram("messaging.client.operation.duration")
        .exactlyPoints(
          PointExpectation.histogram
            .count(1)
            .attributesExact(attributes("send", Attribute("messaging.operation.type", "send"))),
          PointExpectation.histogram
            .count(1)
            .attributesExact(attributes("commit", Attribute("messaging.operation.type", "settle")))
        )
    )
  }

  test("disable helpers retain earlier hooks and later modifiers observe their suppressed results") {
    val config = KafkaMetrics.Config.default
      .withMeasurementSetup { ctx =>
        if (ctx.consumerGroup.contains("workers")) Some(MeasurementSetup.default) else None
      }
      .withoutProcessing
      .modifyMeasurementSetup { (ctx, setup) =>
        ctx.measurement match {
          case Measurement.ProcessDuration => setup
          case _                           => setup.map(_.withConsumerGroup(false))
        }
      }
    check(config) { metrics =>
      val consumer = metrics.consumerMetrics(Some("workers"))
      consumer.receive(Chunk.singleton(record))(consumer.process(record)(IO.unit)) *>
        metrics.consumerMetrics(Some("excluded")).receive(Chunk.singleton(record))(IO.unit)
    }(count("messaging.client.consumed.messages", 1L, attributes("poll")))
  }

  test("submission and explicit attempt counts can select different dimensions on their shared instrument") {
    val config = KafkaMetrics.Config.default.withMeasurementSetup { ctx =>
      ctx.measurement match {
        case Measurement.SubmittedMessages =>
          Some(
            MeasurementSetup.default.withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("submitted")))
          )
        case Measurement.SendAttempt =>
          Some(
            MeasurementSetup.default.withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("attempted")))
          )
        case _ => None
      }
    }
    check(config) { metrics =>
      for {
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics.producer(raw).produce(input).flatten
        _ <- metrics.producerMetrics.recordSendAttempt("orders", Some(2), Some(new IllegalArgumentException("broker")))
      } yield ()
    }(
      MetricExpectation
        .sum[Long]("messaging.client.sent.messages")
        .exactlyPoints(
          PointExpectation
            .numeric(1L)
            .attributesExact(attributes("send", Attribute("messaging.destination.template", "submitted"))),
          PointExpectation
            .numeric(1L)
            .attributesExact(
              attributes(
                "send",
                Attribute("messaging.destination.template", "attempted"),
                Attribute("error.type", "java.lang.IllegalArgumentException")
              )
            )
        )
    )
  }

  test(
    "send setup runs at acknowledgment completion with assigned coordinates and records once across concurrent awaits"
  ) {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val provider: MeterProvider[IO] = kit.meterProvider
      val config = named.withPartitionIds.modifyMeasurementSetup { (ctx, setup) =>
        if (
          ctx.measurement == Measurement.SendDuration && ctx.destinations != Set(MetricDestination("orders", Some(7)))
        ) None
        else setup
      }
      val metadata = new RecordMetadata(new TopicPartition("orders", 7), 42L, 0, 0L, 0, 0)
      for {
        metrics <- KafkaMetrics.create[IO](config)
        await <- metrics.producer(StubKafkaProducer.withResultMetadata[String, String](metadata)).produce(input)
        before <- kit.collectMetrics
        _ = assertMetrics(
          before,
          count(
            "messaging.client.sent.messages",
            1L,
            attributes("send", Attribute("messaging.destination.name", "orders"))
          )
        )
        _ <- (await, await).parTupled
        after <- kit.collectMetrics
      } yield assertMetrics(
        after,
        count(
          "messaging.client.sent.messages",
          1L,
          attributes("send", Attribute("messaging.destination.name", "orders"))
        ),
        duration(
          "messaging.client.operation.duration",
          attributes(
            "send",
            Attribute("messaging.operation.type", "send"),
            Attribute("messaging.destination.name", "orders"),
            Attribute("messaging.destination.partition.id", "7")
          )
        )
      )
    }
  }

  private val inputOnly = named.withPartitionIds.modifyMeasurementSetup { (ctx, setup) =>
    if (ctx.measurement == Measurement.SendDuration && ctx.destinations == Set(MetricDestination("orders", None))) setup
    else None
  }

  test("failed send setup uses input coordinates and retains error classification") {
    val failure = new IllegalStateException("broker")
    check(inputOnly) { metrics =>
      metrics
        .producer(StubKafkaProducer.failingAwait[String, String](failure))
        .produce(input)
        .flatten
        .attempt
        .map(result => assertEquals(result, Left(failure)))
    }(
      duration(
        "messaging.client.operation.duration",
        attributes(
          "send",
          Attribute("messaging.operation.type", "send"),
          Attribute("messaging.destination.name", "orders"),
          Attribute("error.type", "java.lang.IllegalStateException")
        )
      )
    )
  }

  test("canceled send setup uses input coordinates and retains cancellation classification") {
    check(inputOnly) { metrics =>
      for {
        raw <- StubKafkaProducer.gatedAwait[String, String]()
        await <- metrics.producer(raw).produce(input)
        fiber <- await.start
        _ <- raw.awaitStarted
        _ <- fiber.cancel
        result <- fiber.join
      } yield assert(result.isCanceled)
    }(
      duration(
        "messaging.client.operation.duration",
        attributes(
          "send",
          Attribute("messaging.operation.type", "send"),
          Attribute("messaging.destination.name", "orders"),
          Attribute("error.type", "canceled")
        )
      )
    )
  }

  test("batch contexts preserve topic-partition associations for processing and offset commits") {
    val coordinates = Set(MetricDestination("orders", Some(2)), MetricDestination("healthchecks", Some(0)))
    val config = named.withMeasurementSetup { ctx =>
      if (ctx.destinations == coordinates && ctx.consumerGroup.contains("workers"))
        Some(MeasurementSetup.default.withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("shared"))))
      else None
    }.withPartitionIds
    check(config) { metrics =>
      val consumer = metrics.consumerMetrics(Some("workers"))
      consumer.processBatch(Chunk(record, ConsumerRecord("healthchecks", 0, 1L, "k", "v")))(IO.unit) *>
        consumer.commitOffsets(offsets + (new TopicPartition("healthchecks", 0) -> new OffsetAndMetadata(2L)))(IO.unit)
    }(
      duration(
        "messaging.process.duration",
        attributes(
          "process",
          Attribute("messaging.destination.template", "shared"),
          Attribute("messaging.consumer.group.name", "workers")
        )
      ),
      duration(
        "messaging.client.operation.duration",
        attributes(
          "commit",
          Attribute("messaging.destination.template", "shared"),
          Attribute("messaging.consumer.group.name", "workers"),
          Attribute("messaging.operation.type", "settle")
        )
      )
    )
  }

  test("empty operations skip setup and modifiers while preserving business effects") {
    val config = KafkaMetrics.Config.default
      .withMeasurementSetup(_ => throw new AssertionError("empty setup"))
      .modifyMeasurementSetup((_, _) => throw new AssertionError("empty modifier"))
    check(config) { metrics =>
      for {
        calls <- Ref.of[IO, Int](0)
        _ <- metrics.producerMetrics
          .produce(Chunk.empty[ProducerRecord[String, String]])(_ =>
            calls.update(_ + 1).as(IO.pure(Chunk.empty[(ProducerRecord[String, String], RecordMetadata)]))
          )
          .flatten
        consumer = metrics.consumerMetrics(None)
        _ <- consumer.processBatch(Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
        _ <- consumer.receive(Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
        _ <- consumer.commitOffsets(Map.empty)(calls.update(_ + 1))
        n <- calls.get
      } yield assertEquals(n, 4)
    }()
  }

  test("suppressed operations preserve handler errors and skip destination mapping") {
    val config = KafkaMetrics.Config.default
      .withMeasurementSetup(_ => None)
      .withDestinationMapping(_ => throw new AssertionError("suppressed mapping"))
    val failure = new IllegalStateException("handler")
    check(config) { metrics =>
      metrics
        .consumerMetrics(None)
        .process(record)(IO.raiseError[Unit](failure))
        .attempt
        .map(result => assertEquals(result, Left(failure)))
    }()
  }
}
