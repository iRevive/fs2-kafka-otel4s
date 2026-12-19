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

import cats.effect.{IO, Ref}
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.internal.{StubKafkaConsumer, StubKafkaProducer}
import fs2.kafka.otel4s.metrics.{KafkaMetrics, Measurement}
import fs2.kafka.otel4s.trace.{ConsumerMetadata, ProducerMetadata}
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, TraceForestExpectation}

final class KafkaTelemetrySuite extends KafkaTelemetryTestSupport {
  private val record = ConsumerRecord("orders", 0, 1L, "key", "value")
  private val records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
  private val offsets = Map(new TopicPartition("orders", 0) -> new OffsetAndMetadata(2L))

  test("combined operations execute each effect once and emit both signals") {
    checkSignals(tracing = true, metrics = true)
  }
  test("tracing-only configuration propagates headers without measurements") {
    checkSignals(tracing = true, metrics = false)
  }
  test("metrics-only configuration preserves headers without tracing metadata lookup") {
    checkSignals(tracing = false, metrics = true)
  }
  test("disabled signals delegate operations without metadata lookup") {
    checkSignals(tracing = false, metrics = false)
  }

  private def checkSignals(tracing: Boolean, metrics: Boolean): IO[Unit] =
    OtelJavaTestkit.inMemory[IO](_.addTextMapPropagators(W3CTraceContextPropagator.getInstance())).use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val configured = if (tracing) KafkaTelemetry.Config.default else KafkaTelemetry.Config.default.withoutTracing
      val config = if (metrics) configured else configured.withoutMetrics
      for {
        calls <- Ref.of[IO, Int](0)
        telemetry <- KafkaTelemetry.create[IO](config)
        producer <- StubKafkaProducer.recorder[String, String]()
        producerMetadata = new ProducerMetadata.Provider[IO] {
          def get: IO[ProducerMetadata] =
            if (tracing) IO.pure(ProducerMetadata(None)) else IO.raiseError(new AssertionError("tracing metadata"))
        }
        consumerMetadata = new ConsumerMetadata.Provider[IO] {
          def get: IO[ConsumerMetadata] =
            if (tracing || metrics) IO.pure(ConsumerMetadata(None, Some("workers")))
            else IO.raiseError(new AssertionError("disabled metadata"))
        }
        operations = telemetry.consumerTelemetry(consumerMetadata)
        _ <- operations.receive(Chunk.singleton(record))(calls.update(_ + 1))
        result <- operations.process(record)(calls.update(_ + 1).as(42))
        _ <- operations.processBatch(Chunk.singleton(record))(calls.update(_ + 1))
        _ <- operations.commitOffsets(offsets)(calls.update(_ + 1))
        producerOperations = telemetry.producerTelemetry(producerMetadata)
        _ <- producerOperations.produce(records)(producer.produce).flatten
        _ <- producerOperations.recordSendAttempt("audit", Some(1), Some(new IllegalArgumentException("broker")))
        count <- calls.get
        completions <- producer.getCompletions
        captured <- producer.getCaptured
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(result, 42)
        assertEquals(count, 4)
        assertEquals(completions, 1)
        assertEquals(captured.exists(_.headers.exists("traceparent")), tracing)
        assertSpans(
          spans,
          if (tracing)
            TraceForestExpectation.unordered(
              root(SpanExpectation.client("poll orders")),
              root(SpanExpectation.consumer("process orders")),
              root(SpanExpectation.consumer("process orders")),
              root(SpanExpectation.client("commit orders")),
              root(SpanExpectation.producer("send orders"))
            )
          else TraceForestExpectation.empty
        )
        val expected =
          if (metrics)
            List(
              MetricExpectation
                .sum[Long]("messaging.client.consumed.messages")
                .exactlyPoints(
                  PointExpectation.numeric(1L).attributesExact(consumerAttributes("poll"))
                ),
              MetricExpectation
                .histogram("messaging.process.duration")
                .exactlyPoints(
                  PointExpectation.histogram.count(2).attributesExact(consumerAttributes("process"))
                ),
              MetricExpectation
                .histogram("messaging.client.operation.duration")
                .exactlyPoints(
                  PointExpectation.histogram
                    .count(1)
                    .attributesExact(consumerAttributes("commit") + Attribute("messaging.operation.type", "settle")),
                  PointExpectation.histogram.count(1).attributesExact(sendAttributes)
                ),
              MetricExpectation
                .sum[Long]("messaging.client.sent.messages")
                .exactlyPoints(
                  PointExpectation
                    .numeric(1L)
                    .attributesExact(
                      Attributes(
                        Attribute("messaging.system.name", "kafka"),
                        Attribute("messaging.operation.name", "send")
                      )
                    ),
                  PointExpectation
                    .numeric(1L)
                    .attributesExact(
                      Attributes(
                        Attribute("messaging.system.name", "kafka"),
                        Attribute("messaging.operation.name", "send"),
                        Attribute("error.type", "java.lang.IllegalArgumentException")
                      )
                    )
                )
            )
          else Nil
        assertMetrics(data, expected: _*)
      }
    }

  test("per-measurement suppression retains tracing and other measurements") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val config = KafkaTelemetry.Config.default.withMetrics(KafkaMetrics.Config.default.modifyMeasurementSetup {
        (ctx, setup) => if (ctx.measurement == Measurement.ProcessDuration) None else setup
      })
      for {
        telemetry <- KafkaTelemetry.create[IO](config)
        consumer = telemetry.consumer(StubKafkaConsumer.metadataOnly[String, String]())
        _ <- consumer.process(record)(IO.unit)
        _ <- consumer.receive(Chunk.singleton(record))(IO.unit)
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertSpans(
          spans,
          TraceForestExpectation.unordered(
            root(SpanExpectation.consumer("process orders")),
            root(SpanExpectation.client("poll orders"))
          )
        )
        assertMetrics(
          data,
          MetricExpectation
            .sum[Long]("messaging.client.consumed.messages")
            .exactlyPoints(
              PointExpectation
                .numeric(1L)
                .attributesExact(
                  consumerAttributes("poll", "consumer-group")
                )
            )
        )
      }
    }
  }

  test("empty operations bypass metadata and measurement policies") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val consumerMetadata = new ConsumerMetadata.Provider[IO] {
        def get: IO[ConsumerMetadata] = IO.raiseError(new AssertionError("empty metadata"))
      }
      val producerMetadata = new ProducerMetadata.Provider[IO] {
        def get: IO[ProducerMetadata] = IO.raiseError(new AssertionError("empty metadata"))
      }
      for {
        calls <- Ref.of[IO, Int](0)
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config.default.withMetrics(
            KafkaMetrics.Config.default.withMeasurementSetup(_ => throw new AssertionError("empty policy"))
          )
        )
        consumer = telemetry.consumerTelemetry(consumerMetadata)
        _ <- consumer.processBatch(Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
        _ <- consumer.receive(Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
        _ <- consumer.commitOffsets(Map.empty)(calls.update(_ + 1))
        _ <- telemetry
          .producerTelemetry(producerMetadata)
          .produce(Chunk.empty[ProducerRecord[String, String]])(_ => calls.update(_ + 1).as(IO.pure(Chunk.empty)))
          .flatten
        count <- calls.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(count, 4)
        assertSpans(spans, TraceForestExpectation.empty)
        assertMetrics(data)
      }
    }
  }

  private def consumerAttributes(operation: String, group: String = "workers"): Attributes = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.operation.name", operation),
    Attribute("messaging.consumer.group.name", group)
  )
  private def sendAttributes: Attributes = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.operation.name", "send"),
    Attribute("messaging.operation.type", "send")
  )
}
