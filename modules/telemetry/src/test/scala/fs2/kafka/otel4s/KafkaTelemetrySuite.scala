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

package fs2.kafka.otel4s

import cats.Applicative
import cats.effect.{Clock, IO, Ref}
import fs2.kafka._
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.trace._
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, TraceForestExpectation}
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import scala.concurrent.duration._

final class KafkaTelemetrySuite extends KafkaTracingTestSupport {
  for (tracing <- List(true, false); metrics <- List(true, false); lowLevel <- List(false, true)) {
    test(s"shared producer owner: tracing=$tracing metrics=$metrics lowLevel=$lowLevel") {
      OtelJavaTestkit
        .inMemory[IO](
          _.addTextMapPropagators(io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator.getInstance())
        )
        .use { kit =>
          implicit val tp: TracerProvider[IO] = kit.tracerProvider
          implicit val mp: MeterProvider[IO] = kit.meterProvider
          implicit val cm: ContextManager[IO] = kit.contextManager
          for {
            now <- Ref.of[IO, FiniteDuration](10.seconds)
            clock = new Clock[IO] {
              def applicative: Applicative[IO] = Applicative[IO]
              def realTime: IO[FiniteDuration] = IO.pure(100.seconds)
              def monotonic: IO[FiniteDuration] = now.get
            }
            config = (if (tracing) KafkaTelemetry.Config.default else KafkaTelemetry.Config.default.withoutTracing)
            configured =
              if (metrics) config.withMetrics(KafkaMetrics.Config.default.withDestinationNames(Set("orders")))
              else config.withoutMetrics
            telemetry <- KafkaTelemetry.create[IO](configured, IO.raiseError[Unit](_))(implicitly, clock, tp, mp, cm)
            producer <- StubKafkaProducer.recorder[String, String]()
            records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
            await <-
              if (lowLevel)
                telemetry
                  .producerTelemetry(ProducerMetadata.Provider.constant[IO](ProducerMetadata(None)))
                  .produce(records)(producer.produce)
              else telemetry.producer(producer).produce(records)
            _ <- now.set(12.seconds)
            _ <- await
            _ <- await
            completions <- producer.getCompletions
            captured <- producer.getCaptured
            spans <- kit.finishedSpans
            measurements <- kit.collectMetrics
          } yield {
            assertEquals(completions, 2)
            assertEquals(captured.head.get.headers.toChain.nonEmpty, tracing)
            assertExpected(
              spans,
              if (tracing)
                TraceForestExpectation.unordered(
                  root(
                    SpanExpectation
                      .producer("send orders")
                      .scopeName("fs2.kafka")
                      .startTimestamp(100.seconds)
                      .endTimestamp(102.seconds)
                  )
                )
              else TraceForestExpectation.empty
            )
            val expected =
              if (metrics)
                List(
                  MetricExpectation
                    .histogram("messaging.client.operation.duration")
                    .unit("s")
                    .scopeName("fs2.kafka")
                    .exactlyPoints(
                      PointExpectation.histogram
                        .count(1)
                        .sum(2.0)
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
              else Nil
            MetricExpectations.checkAll(measurements, expected) match {
              case Right(_)     => ()
              case Left(errors) => fail(MetricExpectations.format(errors))
            }
          }
        }
    }
  }

  test("a failing metric destination mapper is contained and diagnosed once") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      val error = new IllegalArgumentException("mapping")
      for {
        errors <- Ref.of[IO, List[Throwable]](Nil)
        metrics <- KafkaMetrics
          .create[IO](KafkaMetrics.Config.default.withDestinationMapping(_ => throw error), e => errors.update(e :: _))
        result <- metrics.consumerMetrics(None).process(ConsumerRecord("orders", 0, 1L, "key", "value"))(IO.pure(42))
        reported <- errors.get
        collected <- kit.collectMetrics
      } yield {
        assertEquals(result, 42)
        assertEquals(reported, List(error))
        assertEquals(MetricExpectations.checkAll(collected, Nil), Right(()))
      }
    }
  }

  for (sampled <- List(true, false); outcome <- List("success", "error", "cancel"); lowLevel <- List(false, true)) {
    test(s"consumer process shares duration and outcome with unsampled support: $sampled/$outcome lowLevel=$lowLevel") {
      OtelJavaTestkit
        .inMemory[IO](
          _.addTracerProviderCustomizer(
            _.setSampler(
              if (sampled) io.opentelemetry.sdk.trace.samplers.Sampler.alwaysOn()
              else io.opentelemetry.sdk.trace.samplers.Sampler.alwaysOff()
            )
          )
        )
        .use { kit =>
          implicit val tp: TracerProvider[IO] = kit.tracerProvider
          implicit val mp: MeterProvider[IO] = kit.meterProvider
          implicit val cm: ContextManager[IO] = kit.contextManager
          val failure = new IllegalStateException("handler")
          for {
            now <- Ref.of[IO, FiniteDuration](10.seconds)
            clock = new Clock[IO] {
              def applicative: Applicative[IO] = Applicative[IO]
              def realTime: IO[FiniteDuration] = IO.pure(100.seconds)
              def monotonic: IO[FiniteDuration] = now.get
            }
            telemetry <- KafkaTelemetry
              .create[IO](KafkaTelemetry.Config.default, IO.raiseError[Unit](_))(implicitly, clock, tp, mp, cm)
            work = now.set(12.seconds) *> (outcome match {
              case "error"  => IO.raiseError[Unit](failure)
              case "cancel" => IO.canceled *> IO.never[Unit]
              case _        => IO.unit
            })
            record = ConsumerRecord("orders", 0, 1L, "key", "value")
            operation =
              if (lowLevel)
                telemetry
                  .consumerTelemetry(
                    ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("consumer-group")))
                  )
                  .process(record)(work)
              else telemetry.consumer(StubKafkaConsumer.metadataOnly[String, String]()).process(record)(work)
            fiber <- operation.attempt.start
            _ <- fiber.join
            spans <- kit.finishedSpans
            measurements <- kit.collectMetrics
          } yield {
            assertExpected(
              spans,
              if (sampled)
                TraceForestExpectation.unordered(
                  root(
                    SpanExpectation
                      .consumer("process orders")
                      .scopeName("fs2.kafka")
                      .startTimestamp(100.seconds)
                      .endTimestamp(102.seconds)
                      .status(
                        if (outcome == "success") org.typelevel.otel4s.oteljava.testkit.trace.StatusExpectation.unset
                        else org.typelevel.otel4s.oteljava.testkit.trace.StatusExpectation.error
                      )
                  )
                )
              else TraceForestExpectation.empty
            )
            val attributes = Attributes(
              Attribute("messaging.system.name", "kafka"),
              Attribute("messaging.operation.name", "process"),
              Attribute("messaging.consumer.group.name", "consumer-group")
            ) ++ (outcome match {
              case "error"  => Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
              case "cancel" => Attributes(Attribute("error.type", "canceled"))
              case _        => Attributes.empty
            })
            MetricExpectations.checkAll(
              measurements,
              List(
                MetricExpectation
                  .histogram("messaging.process.duration")
                  .unit("s")
                  .exactlyPoints(
                    PointExpectation.histogram.count(1).sum(2.0).attributesExact(attributes)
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

  test("disabled sends skip destination mapping and retain the original two-stage effect") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        errors <- Ref.of[IO, Int](0)
        config = KafkaMetrics.Config.default.withoutSends
          .withDestinationMapping(_ => throw new IllegalStateException("disabled mapper"))
        metrics <- KafkaMetrics.create[IO](config, _ => errors.update(_ + 1))
        producer <- StubKafkaProducer.recorder[String, String]()
        await <- metrics.producerMetrics.produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))(
          producer.produce
        )
        _ <- await
        count <- producer.getCompletions
        reported <- errors.get
      } yield {
        assertEquals(count, 1)
        assertEquals(reported, 0)
      }
    }
  }

  for (tracing <- List(true, false); metrics <- List(true, false)) {
    test(s"empty low-level inputs bypass metadata and telemetry: $tracing/$metrics") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val consumerMetadata = new ConsumerMetadata.Provider[IO] {
          def get: IO[ConsumerMetadata] = IO.raiseError(new IllegalStateException("unexpected metadata"))
        }
        val producerMetadata = new ProducerMetadata.Provider[IO] {
          def get: IO[ProducerMetadata] = IO.raiseError(new IllegalStateException("unexpected metadata"))
        }
        val tracingConfig = if (tracing) KafkaTelemetry.Config.default else KafkaTelemetry.Config.default.withoutTracing
        val config = if (metrics) tracingConfig else tracingConfig.withoutMetrics
        for {
          calls <- Ref.of[IO, Int](0)
          telemetry <- KafkaTelemetry.create[IO](config, IO.raiseError[Unit](_))
          consumer = telemetry.consumerTelemetry(consumerMetadata)
          _ <- consumer.processBatch(fs2.Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
          _ <- consumer.receive(fs2.Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
          _ <- consumer.commitOffsets(Map.empty)(calls.update(_ + 1))
          _ <- telemetry
            .producerTelemetry(producerMetadata)
            .produce(fs2.Chunk.empty[ProducerRecord[String, String]])(_ =>
              calls
                .update(_ + 1)
                .as(
                  IO.pure(
                    fs2.Chunk.empty[(ProducerRecord[String, String], org.apache.kafka.clients.producer.RecordMetadata)]
                  )
                )
            )
            .flatten
          count <- calls.get
          spans <- kit.finishedSpans
          data <- kit.collectMetrics
        } yield {
          assertEquals(count, 4)
          assertExpected(spans, TraceForestExpectation.empty)
          assertEquals(MetricExpectations.checkAll(data, Nil), Right(()))
        }
      }
    }
  }

  for (tracing <- List(true, false); metrics <- List(true, false)) {
    test(s"low-level consumer signals share delivery and commit boundaries: $tracing/$metrics") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val tracingConfig = if (tracing) KafkaTelemetry.Config.default else KafkaTelemetry.Config.default.withoutTracing
        val config = if (metrics) tracingConfig else tracingConfig.withoutMetrics
        for {
          calls <- Ref.of[IO, Int](0)
          telemetry <- KafkaTelemetry.create[IO](config, IO.raiseError[Unit](_))
          operations = telemetry.consumerTelemetry(
            ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("workers")))
          )
          records = fs2.Chunk.singleton(ConsumerRecord("orders", 0, 1L, "key", "value"))
          _ <- operations.receive(records)(calls.update(_ + 1))
          _ <- operations.processBatch(records)(calls.update(_ + 1))
          _ <- operations.commitOffsets(
            Map(
              new org.apache.kafka.common.TopicPartition("orders", 0) ->
                new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
            )
          )(calls.update(_ + 1))
          count <- calls.get
          spans <- kit.finishedSpans
          data <- kit.collectMetrics
        } yield {
          assertEquals(count, 3)
          assertExpected(
            spans,
            if (tracing)
              TraceForestExpectation.unordered(
                root(SpanExpectation.client("poll orders")),
                root(SpanExpectation.consumer("process orders")),
                root(SpanExpectation.client("commit orders"))
              )
            else TraceForestExpectation.empty
          )
          def attributes(operation: String): Attributes = Attributes(
            Attribute("messaging.system.name", "kafka"),
            Attribute("messaging.consumer.group.name", "workers"),
            Attribute("messaging.operation.name", operation)
          )
          val expected =
            if (metrics)
              List(
                MetricExpectation
                  .sum[Long]("messaging.client.consumed.messages")
                  .exactlyPoints(PointExpectation.numeric(1L).attributesExact(attributes("poll"))),
                MetricExpectation
                  .histogram("messaging.process.duration")
                  .exactlyPoints(PointExpectation.histogram.count(1).attributesExact(attributes("process"))),
                MetricExpectation
                  .histogram("messaging.client.operation.duration")
                  .exactlyPoints(
                    PointExpectation.histogram
                      .count(1)
                      .attributesExact(
                        attributes("commit") +
                          Attribute("messaging.operation.type", "settle")
                      )
                  )
              )
            else Nil
          MetricExpectations.checkAll(data, expected) match {
            case Right(_)     => ()
            case Left(errors) => fail(MetricExpectations.format(errors))
          }
        }
      }
    }
  }

  test("disabled consumer metrics bypass low-level metadata resolution") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val metadata = new ConsumerMetadata.Provider[IO] {
        def get: IO[ConsumerMetadata] = IO.raiseError(new IllegalStateException("unexpected metadata"))
      }
      for {
        calls <- Ref.of[IO, Int](0)
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config.default.withoutTracing
            .withMetrics(KafkaMetrics.Config.default.withoutProcessing.withoutCommits.withoutDeliveryCounts),
          IO.raiseError[Unit](_)
        )
        operations = telemetry.consumerTelemetry(metadata)
        record = ConsumerRecord("orders", 0, 1L, "key", "value")
        records = fs2.Chunk.singleton(record)
        _ <- operations.process(record)(calls.update(_ + 1))
        _ <- operations.processBatch(records)(calls.update(_ + 1))
        _ <- operations.receive(records)(calls.update(_ + 1))
        _ <- operations.commitOffsets(
          Map(
            new org.apache.kafka.common.TopicPartition("orders", 0) ->
              new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
          )
        )(calls.update(_ + 1))
        count <- calls.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(count, 4)
        assertExpected(spans, TraceForestExpectation.empty)
        assertEquals(MetricExpectations.checkAll(data, Nil), Right(()))
      }
    }
  }

}
