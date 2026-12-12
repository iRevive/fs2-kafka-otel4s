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

import cats.Applicative
import cats.effect.{Clock, IO, Ref}
import fs2.kafka._
import fs2.kafka.otel4s.trace.{StubKafkaConsumer, StubKafkaProducer, TracedKafkaProducer}
import munit.CatsEffectSuite
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import scala.concurrent.duration._

final class KafkaMetricsClientSuite extends CatsEffectSuite {
  final class OpaqueKey(val value: String)
  final class ReboundKey(val value: Int)

  test("metrics producer binding and serializer rebinding require no key renderer or tracing capabilities") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics
          .create[IO](KafkaMetrics.Config.default.withDestinationNames(Set("orders")), IO.raiseError[Unit](_))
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
          clock = new Clock[IO] {
            def applicative: Applicative[IO] = Applicative[IO]
            def realTime: IO[FiniteDuration] = IO.pure(100.seconds)
            def monotonic: IO[FiniteDuration] = now.get
          }
          metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default, IO.raiseError[Unit](_))(implicitly, clock, mp)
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
  test("binding a known instrumented producer twice is rejected before sending") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default, IO.raiseError[Unit](_))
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

}
