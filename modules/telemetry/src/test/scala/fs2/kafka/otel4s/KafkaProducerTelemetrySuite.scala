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

import cats.effect.{IO, Outcome, Ref}
import fs2.kafka._
import fs2.kafka.otel4s.internal.{StubKafkaProducer, TestTemporal}
import fs2.kafka.otel4s.trace.KafkaTracer
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}
import scala.concurrent.duration._

final class KafkaProducerTelemetrySuite extends KafkaTelemetryTestSupport {
  private val records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
  private val sendAttributes = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.operation.name", "send"),
    Attribute("messaging.operation.type", "send")
  )

  test("concurrent repeated awaits execute normally but complete both signals once") {
    withTelemetry { (kit, telemetry) =>
      for {
        raw <- StubKafkaProducer.gatedAwait[String, String]()
        producer = telemetry.producer(raw)
        await <- producer.produce(records)
        first <- await.start
        second <- await.start
        _ <- raw.awaitStarted
        _ <- raw.releaseAwait
        _ <- first.joinWithNever
        _ <- second.joinWithNever
        completions <- raw.getCompletions
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(completions, 2)
        assertSpans(spans, TraceForestExpectation.unordered(root(SpanExpectation.producer("send orders"))))
        assertMetrics(data, sendDuration(), sentCount)
      }
    }
  }

  test("abandoned awaits count submissions and leave span and duration unfinished") {
    withTelemetry { (kit, telemetry) =>
      for {
        raw <- StubKafkaProducer.recorder[String, String]()
        await <- telemetry.producer(raw).produce(records)
        completions <- raw.getCompletions
        beforeSpans <- kit.finishedSpans
        beforeMetrics <- kit.collectMetrics
        _ = {
          assertEquals(completions, 0)
          assertSpans(beforeSpans, TraceForestExpectation.empty)
          assertMetrics(beforeMetrics, sentCount)
        }
        _ <- await
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertSpans(spans, TraceForestExpectation.unordered(root(SpanExpectation.producer("send orders"))))
        assertMetrics(data, sendDuration(), sentCount)
      }
    }
  }

  test("outer submission errors finalize both signals without inventing sent counts") {
    checkFailure(outer = true)
  }
  test("acknowledgment errors finalize both signals and retain submission counts") {
    checkFailure(outer = false)
  }
  private def checkFailure(outer: Boolean): IO[Unit] =
    withTelemetry { (kit, telemetry) =>
      val error = new IllegalStateException("send failed")
      val raw =
        if (outer) StubKafkaProducer.failingOuter[String, String](error)
        else StubKafkaProducer.failingAwait[String, String](error)
      for {
        result <- telemetry.producer(raw).produce(records).flatten.attempt
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(result, Left(error))
        val errors = Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
        assertSpans(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation.producer("send orders").status(StatusExpectation.error).attributesSubset(errors)
            )
          )
        )
        assertMetrics(data, (List(sendDuration(errors)) ++ (if (outer) Nil else List(sentCount))): _*)
      }
    }

  test("canceled await retains cancellation for both signals and counts submitted messages") {
    withTelemetry { (kit, telemetry) =>
      for {
        raw <- StubKafkaProducer.gatedAwait[String, String]()
        await <- telemetry.producer(raw).produce(records)
        fiber <- await.start
        _ <- raw.awaitStarted
        _ <- fiber.cancel
        result <- fiber.join
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(result, Outcome.Canceled[IO, Throwable, ProducerResult[String, String]]())
        val errors = Attributes(Attribute("error.type", "canceled"))
        assertSpans(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation.producer("send orders").status(StatusExpectation.error).attributesSubset(errors)
            )
          )
        )
        assertMetrics(data, sendDuration(errors), sentCount)
      }
    }
  }

  test("suppressed send spans retain propagation and duration timing across delayed awaits") {
    OtelJavaTestkit.inMemory[IO](_.addTextMapPropagators(W3CTraceContextPropagator.getInstance())).use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        now <- Ref.of[IO, FiniteDuration](10.seconds)
        temporal = TestTemporal(IO.pure(100.seconds), now.get)
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config.default.withTracing(
            KafkaTracer.Config.default.withoutSendSpans
          )
        )(using temporal, tp, mp, cm)
        tracer <- tp.get("caller")
        raw <- StubKafkaProducer.recorder[String, String]()
        await <- tracer.span("caller").surround(telemetry.producer(raw).produce(records))
        _ <- now.set(12.seconds)
        _ <- await
        captured <- raw.getCaptured
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assert(captured.exists(_.headers.exists("traceparent")))
        assertSpans(spans, TraceForestExpectation.unordered(root(SpanExpectation.internal("caller"))))
        assertMetrics(
          data,
          MetricExpectation
            .histogram("messaging.client.operation.duration")
            .exactlyPoints(
              PointExpectation.histogram.count(1).sum(2.0).attributesExact(sendAttributes)
            ),
          sentCount
        )
      }
    }
  }

  test("serializer rebinding retains one producer owner and key-rendering evidence") {
    withTelemetry { (kit, telemetry) =>
      for {
        raw <- StubKafkaProducer.recorder[String, String]()
        producer = telemetry
          .producer(raw)
          .tracedWithSerializers(Serializer.asNull[IO, Int], Serializer.asNull[IO, String])
        _ <- producer.produce(ProducerRecords.one(ProducerRecord("orders", 42, "value"))).flatten
        completions <- raw.getCompletions
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(completions, 1)
        assertSpans(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation.producer("send orders").attributesSubset(Attributes(Attribute("kafka.message.key", "42")))
            )
          )
        )
        assertMetrics(data, sendDuration(), sentCount)
      }
    }
  }

  private def withTelemetry(test: (OtelJavaTestkit[IO], KafkaTelemetry[IO]) => IO[Unit]): IO[Unit] =
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      KafkaTelemetry.create[IO](KafkaTelemetry.Config.default).flatMap(test(kit, _))
    }
  private def sendDuration(errors: Attributes = Attributes.empty): MetricExpectation =
    MetricExpectation
      .histogram("messaging.client.operation.duration")
      .unit("s")
      .exactlyPoints(
        PointExpectation.histogram.count(1).attributesExact(sendAttributes ++ errors)
      )
  private def sentCount: MetricExpectation =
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
          )
      )
}
