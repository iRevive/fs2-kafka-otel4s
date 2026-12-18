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
import cats.effect.{Deferred, IO}
import fs2.kafka._
import fs2.kafka.producer.MkProducer
import munit.CatsEffectSuite
import org.apache.kafka.clients.producer.{Callback, MockProducer, ProducerRecord => JavaRecord, RecordMetadata}
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}

final class ProducerSubmissionSuite extends CatsEffectSuite {
  private val failure = new IllegalStateException("send failure")
  private val attributes = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.operation.name", "send"),
    Attribute("messaging.destination.name", "orders")
  )

  for (outcome <- List("success", "serialization", "send", "acknowledgment")) {
    test(s"successful outer submission counts without awaiting; failure at $outcome") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        val attempts = new java.util.concurrent.atomic.AtomicInteger(0)
        val mock = new MockProducer[Array[Byte], Array[Byte]](
          outcome != "acknowledgment",
          null,
          new ByteArraySerializer,
          new ByteArraySerializer
        ) {
          override def send(
              record: JavaRecord[Array[Byte], Array[Byte]],
              callback: Callback
          ): java.util.concurrent.Future[RecordMetadata] = {
            if (attempts.incrementAndGet() == 2 && outcome == "send") throw failure
            super.send(record, callback)
          }
        }
        implicit val mk: MkProducer[IO] = new MkProducer[IO] {
          def apply[G[_]](settings: ProducerSettings[G, _, _]): IO[KafkaByteProducer] = IO.pure(mock)
        }
        val key = Serializer.instance[IO, Int] { (_, _, value) =>
          if (value == 2 && outcome == "serialization") IO.raiseError(failure)
          else IO.pure(Array(value.toByte))
        }
        val settings = ProducerSettings[IO, Int, String](key, Serializer[IO, String])
        KafkaProducer.resource(settings).use { raw =>
          for {
            metrics <- KafkaMetrics.create[IO](
              KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withoutSends.withDestinationNames(Set("orders"))
            )
            result <- metrics
              .producer(raw)
              .produce(
                ProducerRecords(
                  List(1, 2, 3).map(ProducerRecord("orders", _, "value"))
                )
              )
              .attempt
            before <- kit.collectMetrics
            _ <-
              if (outcome == "acknowledgment") {
                IO(mock.errorNext(failure)) *> IO(mock.completeNext()) *> IO(mock.completeNext()) *>
                  result.toOption.get.attempt.map(value => assertEquals(value, Left(failure)))
              } else IO.unit
            after <- kit.collectMetrics
          } yield {
            val submitted = outcome == "success" || outcome == "acknowledgment"
            assertEquals(result.isRight, submitted)
            assertEquals(attempts.get(), if (outcome == "serialization") 1 else if (outcome == "send") 2 else 3)
            val expected =
              if (submitted)
                List(
                  MetricExpectation
                    .sum[Long]("messaging.client.sent.messages")
                    .unit("{message}")
                    .exactlyPoints(PointExpectation.numeric(3L).attributesExact(attributes))
                )
              else Nil
            assertEquals(MetricExpectations.checkAll(before, expected), Right(()))
            assertEquals(MetricExpectations.checkAll(after, expected), Right(()))
            if (!submitted) {
              assert(!MetricExpectations.exists(after, MetricExpectation.name("messaging.client.sent.messages")))
            }
          }
        }
      }
    }
  }

  test("awaits do not recount; repeated outer submission does; empty submissions do not count") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withoutSends.withDestinationNames(Set("orders"))
        )
        raw <- StubKafkaProducer.recorder[String, String]()
        producer = metrics.producer(raw)
        submit = producer.produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))
        await <- submit
        _ <- await.both(await)
        _ <- submit // Abandon this await; the submission still counts.
        _ <- producer.produce(fs2.Chunk.empty[ProducerRecord[String, String]])
        data <- kit.collectMetrics
      } yield assertEquals(
        MetricExpectations.checkAll(
          data,
          List(
            MetricExpectation
              .sum[Long]("messaging.client.sent.messages")
              .exactlyPoints(PointExpectation.numeric(2L).attributesExact(attributes))
          )
        ),
        Right(())
      )
    }
  }

  test("submission counts group input destinations and contain mapping failures") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        reports <- cats.effect.Ref.of[IO, List[Throwable]](Nil)
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config
            .default[IO](IO.raiseError[Unit](_))
            .withoutSends
            .withPartitionIds(true)
            .withDestinationMapping {
              case "bad" => throw failure
              case topic => Some(KafkaMetrics.Destination.Name(topic))
            }
            .withErrorReporter(error => reports.update(error :: _))
        )
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics
          .producer(raw)
          .produce(
            ProducerRecords(
              List(
                ProducerRecord("orders", "one", "value").withPartition(0),
                ProducerRecord("orders", "two", "value").withPartition(0),
                ProducerRecord("other", "three", "value"),
                ProducerRecord("bad", "four", "value")
              )
            )
          )
        data <- kit.collectMetrics
        reported <- reports.get
      } yield {
        assertEquals(reported, List(failure))
        assertEquals(
          MetricExpectations.checkAll(
            data,
            List(
              MetricExpectation
                .sum[Long]("messaging.client.sent.messages")
                .exactlyPoints(
                  PointExpectation
                    .numeric(2L)
                    .attributesExact(attributes + Attribute("messaging.destination.partition.id", "0")),
                  PointExpectation
                    .numeric(1L)
                    .attributesExact(
                      Attributes(
                        Attribute("messaging.system.name", "kafka"),
                        Attribute("messaging.operation.name", "send"),
                        Attribute("messaging.destination.name", "other")
                      )
                    )
                )
            )
          ),
          Right(())
        )
      }
    }
  }

  test("disabled sent counts do not evaluate destination mapping") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config
            .default[IO](IO.raiseError[Unit](_))
            .withoutSends
            .withoutSentCounts
            .withDestinationMapping(_ => throw failure)
        )
        raw <- StubKafkaProducer.recorder[String, String]()
        _ <- metrics.producer(raw).produce(ProducerRecords.one(ProducerRecord("orders", "key", "value"))).flatten
        data <- kit.collectMetrics
      } yield assert(!MetricExpectations.exists(data, MetricExpectation.name("messaging.client.sent.messages")))
    }
  }

  test("canceled submission does not count") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        started <- Deferred[IO, Unit]
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withoutSends)
        fiber <- metrics.producerMetrics
          .produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))(_ =>
            started.complete(()) *> IO.never[IO[ProducerResult[String, String]]]
          )
          .start
        _ <- started.get
        _ <- fiber.cancel
        data <- kit.collectMetrics
      } yield assert(!MetricExpectations.exists(data, MetricExpectation.name("messaging.client.sent.messages")))
    }
  }
}
