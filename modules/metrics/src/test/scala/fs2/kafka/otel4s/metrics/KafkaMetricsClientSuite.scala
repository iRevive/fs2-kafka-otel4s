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
import fs2.kafka._
import fs2.kafka.otel4s.trace.{StubKafkaConsumer, TracedKafkaProducer}
import munit.CatsEffectSuite
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import scala.concurrent.duration._

final class KafkaMetricsClientSuite extends CatsEffectSuite {
  final class OpaqueKey(val value: String)
  final class ReboundKey(val value: Int)

  private val named = KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withDestinationNames(Set("orders"))
  private val destination = Attributes(Attribute("messaging.destination.name", "orders"))
  for (
    (label, config, dimensions) <- List(
      ("default", named, destination),
      ("enabled", named.withPartitionIds(true), destination + Attribute("messaging.destination.partition.id", "0")),
      ("disabled again", named.withPartitionIds(true).withPartitionIds(false), destination),
      (
        "template",
        KafkaMetrics.Config
          .default[IO](IO.raiseError[Unit](_))
          .withPartitionIds(true)
          .withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}"))),
        Attributes(Attribute("messaging.destination.template", "orders-{tenant}"))
      ),
      ("unnamed", KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withPartitionIds(true), Attributes.empty)
    )
  ) {
    test(s"partition policy applies to all metric instruments: $label") {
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
          _ <- consumer.receive(fs2.Chunk.singleton(record))(IO.unit)
          _ <- consumer.process(record)(IO.unit)
          _ <- consumer.commitOffsets(
            Map(
              new org.apache.kafka.common.TopicPartition("orders", 0) ->
                new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
            )
          )(IO.unit)
          data <- kit.collectMetrics
        } yield {
          val base = dimensions + Attribute("messaging.system.name", "kafka")
          MetricExpectations.checkAll(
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
            )
          ) match {
            case Right(_)     => ()
            case Left(errors) => fail(MetricExpectations.format(errors))
          }
        }
      }
    }
  }

  test("metrics producer binding and serializer rebinding require no key renderer or tracing capabilities") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics
          .create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withDestinationNames(Set("orders")))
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
        MetricExpectations.checkAll(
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
          )
        ) match {
          case Right(_)     => ()
          case Left(errors) => fail(MetricExpectations.format(errors))
        }
      }
    }
  }

  for (outcome <- List("success", "error", "cancel")) {
    test(s"metrics consumer counts one delivery and commits only after processing success: $outcome") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        for {
          now <- Ref.of[IO, FiniteDuration](10.seconds)
          temporal = TestTemporal(IO.pure(100.seconds), now.get)
          metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))(temporal, mp)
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
          MetricExpectations.checkAll(data, expected) match {
            case Right(_)     => ()
            case Left(errors) => fail(MetricExpectations.format(errors))
          }
        }
      }
    }
  }
  test("destination mapping failures are reported once without replacing operation outcomes") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      val mappingError = new IllegalArgumentException("destination mapping")
      val businessError = new IllegalStateException("handler")
      for {
        reports <- Ref.of[IO, List[Throwable]](Nil)
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config
            .default[IO](IO.raiseError[Unit](_))
            .withDestinationMapping(_ => throw mappingError)
            .withErrorReporter(error =>
              reports.update(error :: _) *> IO.raiseError[Unit](new IllegalStateException("diagnostic sink"))
            )
        )
        raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
        record = ConsumerRecord("orders", 0, 1L, new OpaqueKey("one"), "value")
        consumer = metrics.consumerMetrics(None)
        produced <- metrics
          .producer(raw)
          .produce(ProducerRecords.one(ProducerRecord("orders", new OpaqueKey("one"), "value")))
          .flatten
        completed <- raw.getCompletions
        delivered <- consumer.receive(fs2.Chunk.singleton(record))(IO.pure(42))
        processed <- consumer.process(record)(IO.raiseError[Unit](businessError)).attempt
        _ <- consumer.commit(fs2.Chunk.singleton(record))(IO.unit)
        _ <- metrics.producerMetrics.recordSendAttempt("orders", None, None)
        reported <- reports.get
        data <- kit.collectMetrics
      } yield {
        assertEquals(produced.size, 0) // The recorder returns an empty result after recording the submission.
        assertEquals(completed, 1)
        assertEquals(delivered, 42)
        assertEquals(processed, Left(businessError))
        assertEquals(reported, List.fill(6)(mappingError))
        MetricExpectations.checkAll(data, Nil) match {
          case Right(_)     => ()
          case Left(errors) => fail(MetricExpectations.format(errors))
        }
      }
    }
  }

  test("binding a known instrumented producer twice is rejected before sending") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
        bound = metrics.producer(TracedKafkaProducer.noop(raw))
        result <- IO(metrics.producer(TracedKafkaProducer.noop(bound))).attempt
        completions <- raw.getCompletions
      } yield {
        assert(result.left.exists(_.isInstanceOf[IllegalArgumentException]))
        assertEquals(completions, 0)
      }
    }
  }

  test("low-level consumer handles bind groups and separate delivery, processing and commits") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        first = metrics.consumerMetrics(Some("first"))
        second = metrics.consumerMetrics(Some("second"))
        record = ConsumerRecord("orders", 0, 1L, new OpaqueKey("one"), "value")
        _ <- first
          .receive(fs2.Chunk.singleton(record))(IO.raiseError[Unit](new IllegalStateException("delivery")))
          .attempt
        _ <- second.process(record)(IO.unit)
        _ <- second.commitOffsets(
          Map(
            new org.apache.kafka.common.TopicPartition("orders", 0) ->
              new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
          )
        )(IO.unit)
        data <- kit.collectMetrics
      } yield {
        def attributes(group: String, operation: String): Attributes = Attributes(
          Attribute("messaging.system.name", "kafka"),
          Attribute("messaging.consumer.group.name", group),
          Attribute("messaging.operation.name", operation)
        )
        MetricExpectations.checkAll(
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
          )
        ) match {
          case Right(_)     => ()
          case Left(errors) => fail(MetricExpectations.format(errors))
        }
      }
    }
  }

  test("low-level producer counts successful submissions automatically") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
        operations = metrics.producerMetrics
        _ <- operations
          .produce(ProducerRecords.one(ProducerRecord("orders", new OpaqueKey("one"), "value")))(raw.produce)
          .flatten
        data <- kit.collectMetrics
      } yield MetricExpectations.checkAll(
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
        )
      ) match {
        case Right(_)     => ()
        case Left(errors) => fail(MetricExpectations.format(errors))
      }
    }
  }

}
