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
import fs2.kafka.ConsumerRecord
import fs2.kafka.otel4s.internal.{StubKafkaConsumer, TestTemporal}
import fs2.kafka.otel4s.trace.{ConsumerMetadata, KafkaTracer}
import io.opentelemetry.sdk.trace.samplers.Sampler
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}
import scala.concurrent.duration._

final class KafkaTelemetryTimingSuite extends KafkaTelemetryTestSupport {
  test("bound processing shares start and end across spans and histograms") {
    checkTiming(bound = true)
  }
  test("low-level processing shares start and end across spans and histograms") {
    checkTiming()
  }
  test("business errors retain matching default classifications in both signals") {
    checkTiming(outcome = "error")
  }
  test("cancellation finalizes both signals and preserves the canceled outcome") {
    checkTiming(outcome = "cancel")
  }
  test("an always-off sampler does not suppress duration measurements") {
    checkTiming(sampled = false)
  }
  test("span setup returning None does not suppress duration measurements") {
    checkTiming(suppressed = true)
  }
  test("wall-clock corrections change span timestamps without changing monotonic durations") {
    checkTiming(wallEnd = 99.seconds)
  }

  private def checkTiming(
      bound: Boolean = false,
      outcome: String = "success",
      sampled: Boolean = true,
      suppressed: Boolean = false,
      wallEnd: FiniteDuration = 102.seconds
  ): IO[Unit] =
    OtelJavaTestkit
      .inMemory[IO](
        _.addTracerProviderCustomizer(
          _.setSampler(if (sampled) Sampler.alwaysOn() else Sampler.alwaysOff())
        )
      )
      .use { kit =>
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val failure = new IllegalStateException("handler")
        val tracing =
          if (suppressed) KafkaTracer.Config.default.withProcessSpanSetup(_ => None) else KafkaTracer.Config.default
        for {
          now <- Ref.of[IO, FiniteDuration](10.seconds)
          wall <- Ref.of[IO, FiniteDuration](100.seconds)
          temporal = TestTemporal(wall.get, now.get)
          telemetry <- KafkaTelemetry
            .create[IO](KafkaTelemetry.Config.default.withTracing(tracing))(using temporal, tp, mp, cm)
          work = wall.set(wallEnd) *> now.set(12.seconds) *> (outcome match {
            case "error"  => IO.raiseError[Int](failure)
            case "cancel" => IO.canceled *> IO.never[Int]
            case _        => IO.pure(42)
          })
          record = ConsumerRecord("orders", 0, 1L, "key", "value")
          operation =
            if (bound) telemetry.consumer(StubKafkaConsumer.metadataOnly[String, String]()).process(record)(work)
            else
              telemetry
                .consumerTelemetry(
                  ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("consumer-group")))
                )
                .process(record)(work)
          fiber <- operation.attempt.start
          result <- fiber.join
          _ <-
            if (outcome == "cancel") IO(assertEquals(result, Outcome.Canceled[IO, Throwable, Either[Throwable, Int]]()))
            else
              result.embed(IO.never).flatMap { value =>
                IO(assertEquals(value, if (outcome == "success") Right(42) else Left(failure)))
              }
          spans <- kit.finishedSpans
          data <- kit.collectMetrics
        } yield {
          val errors = outcome match {
            case "error"  => Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
            case "cancel" => Attributes(Attribute("error.type", "canceled"))
            case _        => Attributes.empty
          }
          assertSpans(
            spans,
            if (sampled && !suppressed)
              TraceForestExpectation.unordered(
                root(
                  SpanExpectation
                    .consumer("process orders")
                    .startTimestamp(100.seconds)
                    .endTimestamp(wallEnd)
                    .status(if (outcome == "success") StatusExpectation.unset else StatusExpectation.error)
                    .attributesSubset(errors)
                )
              )
            else TraceForestExpectation.empty
          )
          assertMetrics(
            data,
            MetricExpectation
              .histogram("messaging.process.duration")
              .unit("s")
              .exactlyPoints(
                PointExpectation.histogram
                  .count(1)
                  .sum(2.0)
                  .attributesExact(
                    Attributes(
                      Attribute("messaging.system.name", "kafka"),
                      Attribute("messaging.operation.name", "process"),
                      Attribute("messaging.consumer.group.name", "consumer-group")
                    ) ++ errors
                  )
              )
          )
        }
      }
}
