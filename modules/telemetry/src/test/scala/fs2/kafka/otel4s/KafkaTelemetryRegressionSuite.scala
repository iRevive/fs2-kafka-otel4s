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

import fs2.kafka.otel4s.internal.StubKafkaProducer
import cats.effect.{IO, Ref}
import fs2.Chunk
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

final class KafkaTelemetryRegressionSuite extends KafkaTracingTestSupport {
  test("multi-topic operations retain a common configured template") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](
          KafkaMetrics.Config
            .default[IO](IO.raiseError[Unit](_))
            .withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}")))
        )
        _ <- metrics
          .consumerMetrics(None)
          .processBatch(
            Chunk(ConsumerRecord("orders-a", 0, 1L, "key", "value"), ConsumerRecord("orders-b", 0, 1L, "key", "value"))
          )(IO.unit)
        data <- kit.collectMetrics
      } yield MetricExpectations.checkAll(
        data,
        List(
          MetricExpectation
            .histogram("messaging.process.duration")
            .exactlyPoints(
              PointExpectation.histogram
                .count(1)
                .attributesExact(
                  Attributes(
                    Attribute("messaging.system.name", "kafka"),
                    Attribute("messaging.operation.name", "process"),
                    Attribute("messaging.destination.template", "orders-{tenant}")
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
  test("common endpoint without a port clears the prior per-signal port") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      val config = KafkaTelemetry.Config
        .default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        .withTracing(KafkaTracer.Config.default.withServerAddress("old", Some(1234)))
        .withServerAddress("new", None)
      for {
        telemetry <- KafkaTelemetry.create[IO](config)
        _ <- telemetry
          .consumer(StubKafkaConsumer.metadataOnly[String, String]())
          .process(ConsumerRecord("orders", 0, 1L, "key", "value"))(IO.unit)
        spans <- kit.finishedSpans
      } yield assertExpected(
        spans,
        TraceForestExpectation.unordered(
          root(
            SpanExpectation
              .consumer("process orders")
              .attributesExact(
                Attributes(
                  Attribute("messaging.system.name", "kafka"),
                  Attribute("messaging.operation.name", "process"),
                  Attribute("messaging.operation.type", "process"),
                  Attribute("messaging.destination.name", "orders"),
                  Attribute("messaging.destination.partition.id", "0"),
                  Attribute("messaging.consumer.group.name", "consumer-group"),
                  Attribute("messaging.client.id", "consumer-client"),
                  Attribute("kafka.message.key", "key"),
                  Attribute("kafka.offset", 1L),
                  Attribute("server.address", "new")
                )
              )
          )
        )
      )
    }
  }
  test("successful send metrics use the acknowledged partition when not specified on input") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        metrics <- KafkaMetrics
          .create[IO](
            KafkaMetrics.Config
              .default[IO](IO.raiseError[Unit](_))
              .withDestinationNames(Set("orders"))
              .withPartitionIds(true)
          )
        producer = StubKafkaProducer.metadataOnly[String, String]()
        await <- metrics.producerMetrics.produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))(
          producer.produce
        )
        _ <- await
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
                    Attribute("messaging.operation.type", "send"),
                    Attribute("messaging.destination.name", "orders"),
                    Attribute("messaging.destination.partition.id", "0")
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

  for (mapping <- List("mixed", "unmapped", "concrete alias")) {
    test(s"multi-topic operations omit ambiguous destination projection: $mapping") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        val config = KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withDestinationMapping { topic =>
          mapping match {
            case "unmapped" if topic == "orders-a" => None
            case "unmapped"                        => Some(KafkaMetrics.Destination.Template("orders-{tenant}"))
            case "concrete alias"                  => Some(KafkaMetrics.Destination.Name("orders"))
            case _                                 => Some(KafkaMetrics.Destination.Template(topic + "-{tenant}"))
          }
        }
        for {
          metrics <- KafkaMetrics.create[IO](config)
          _ <- metrics
            .consumerMetrics(None)
            .processBatch(
              Chunk(
                ConsumerRecord("orders-a", 0, 1L, "key", "value"),
                ConsumerRecord("orders-b", 0, 2L, "key", "value")
              )
            )(IO.unit)
          data <- kit.collectMetrics
        } yield MetricExpectations.checkAll(
          data,
          List(
            MetricExpectation
              .histogram("messaging.process.duration")
              .exactlyPoints(
                PointExpectation.histogram
                  .count(1)
                  .attributesExact(
                    Attributes(
                      Attribute("messaging.system.name", "kafka"),
                      Attribute("messaging.operation.name", "process")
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

  for (combined <- List(true, false); replace <- List(true, false)) {
    test(s"resource factories use the metrics configuration's reporter: combined=$combined replace=$replace") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val failure = new IllegalArgumentException("destination mapping")
        val record = ConsumerRecord("orders", 0, 1L, "key", "value")
        for {
          reports <- Ref.of[IO, Vector[(String, Throwable)]](Vector.empty)
          initial = KafkaMetrics.Config.default[IO](error => reports.update(_ :+ ("original" -> error)))
          reportedConfig =
            if (replace) initial.withErrorReporter(error => reports.update(_ :+ ("replacement" -> error)))
            else initial
          config = reportedConfig
            .withDestinationMapping(_ => throw failure)
            .withServerAddress("kafka.internal", Some(9092))
          result <-
            if (combined)
              KafkaTelemetry
                .resource[IO](KafkaTelemetry.Config.default(config))
                .use(
                  _.consumerTelemetry(ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, None)))
                    .process(record)(IO.pure(42))
                )
            else KafkaMetrics.resource[IO](config).use(_.consumerMetrics(None).process(record)(IO.pure(42)))
          reported <- reports.get
          spans <- kit.finishedSpans
          measurements <- kit.collectMetrics
        } yield {
          assertEquals(result, 42)
          assertEquals(reported, Vector((if (replace) "replacement" else "original") -> failure))
          assertExpected(
            spans,
            if (combined) TraceForestExpectation.unordered(root(SpanExpectation.consumer("process orders")))
            else TraceForestExpectation.empty
          )
          assertEquals(MetricExpectations.checkAll(measurements, Nil), Right(()))
        }
      }
    }
  }

}
