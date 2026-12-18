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

package fs2.kafka.otel4s.trace

import cats.arrow.FunctionK
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.internal.TraceOperation
import io.opentelemetry.sdk.common.Clock
import io.opentelemetry.sdk.trace.samplers.Sampler
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.trace.SpanFinalizer
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.trace.{
  EventExpectation,
  SpanExpectation,
  StatusExpectation,
  TraceForestExpectation
}

import java.io.PrintWriter
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import scala.concurrent.duration._

final class TraceOperationSuite extends KafkaTracingTestSupport {
  private val failure = new IllegalStateException("finalizer")

  test("throwing result attributes still finalize a regular operation with the business outcome") {
    throwingResultAttributes(deferred = false)
  }

  test("throwing result attributes still finalize a deferred operation with the business outcome") {
    throwingResultAttributes(deferred = true)
  }

  private def throwingResultAttributes(deferred: Boolean): IO[Unit] = {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        tracer <- kit.tracerProvider.get("test")
        observer = TraceOperation.resultObserver[IO, Int](
          tracer.spanBuilder("operation"),
          KafkaTracer.Config.Defaults.spanFinalizationStrategy,
          _ => throw failure
        )
        result <- (if (deferred) OperationLifecycle.deferred(observer)(IO.pure(IO.pure(42))).flatten
                   else OperationLifecycle.run(observer)(IO.pure(42))).attempt
        spans <- kit.finishedSpans
      } yield {
        assertEquals(result, Left(failure))
        assertExpected(
          spans,
          TraceForestExpectation.unordered(
            root(SpanExpectation.internal("operation").status(StatusExpectation.unset).eventCount(0))
          )
        )
      }
    }
  }

  test("event observation time is independent of the frozen operation completion time") {
    val observed = new AtomicLong(200.seconds.toNanos)
    val backendClock = new Clock {
      def now(): Long = observed.get()
      def nanoTime(): Long = observed.get()
    }
    OtelJavaTestkit.inMemory[IO](_.addTracerProviderCustomizer(_.setClock(backendClock))).use { kit =>
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        now <- Ref.of[IO, FiniteDuration](10.seconds)
        temporal = TestTemporal(now.get.map(_ + 90.seconds), now.get)
        tracer <- kit.tracerProvider.get("test")
        result <- {
          val updates: SpanFinalizer.Strategy = { case outcome: Resource.ExitCase.Errored =>
            KafkaTracer.Config.Defaults.spanFinalizationStrategy(outcome) |+| SpanFinalizer.addEvent("completed")
          }
          val slow = new OperationObserver[IO, Int] {
            def start(time: OperationStart): IO[ObservedOperation[IO, Int]] =
              IO.pure(
                ObservedOperation(
                  FunctionK.id[IO],
                  _ => now.set(100.seconds) *> IO(observed.set(300.seconds.toNanos))
                )
              )
          }
          OperationLifecycle
            .run(
              TraceOperation.observer[IO, Int](tracer.spanBuilder("operation"), updates).followedBy(slow)
            )(now.set(12.seconds) *> IO.raiseError[Int](failure))(temporal)
            .attempt
        }
        spans <- kit.finishedSpans
      } yield {
        assertEquals(result, Left(failure))
        assertExpected(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation
                .internal("operation")
                .startTimestamp(100.seconds)
                .endTimestamp(102.seconds)
                .exactlyEvents(
                  EventExpectation
                    .name("exception")
                    .timestamp(300.seconds)
                    .attributesSubset(
                      Attribute("exception.type", "java.lang.IllegalStateException"),
                      Attribute("exception.message", "finalizer")
                    ),
                  EventExpectation.name("completed").timestamp(300.seconds).attributesEmpty
                )
            )
          )
        )
      }
    }
  }

  test("unsampled operations do not render exception stack traces") {
    OtelJavaTestkit
      .inMemory[IO](
        _.addTracerProviderCustomizer(
          _.setSampler(
            Sampler.alwaysOff()
          )
        )
      )
      .use { kit =>
        implicit val cm: ContextManager[IO] = kit.contextManager
        val renders = new AtomicInteger(0)
        val error = new IllegalStateException("work") {
          override def printStackTrace(writer: PrintWriter): Unit = {
            renders.incrementAndGet()
            super.printStackTrace(writer)
          }
        }
        for {
          tracer <- kit.tracerProvider.get("test")
          result <- {
            OperationLifecycle
              .run(
                TraceOperation.observer[IO, Int](
                  tracer.spanBuilder("operation"),
                  KafkaTracer.Config.Defaults.spanFinalizationStrategy
                )
              )(IO.raiseError[Int](error))
              .attempt
          }
          spans <- kit.finishedSpans
        } yield {
          assertEquals(result, Left(error))
          assertEquals(renders.get(), 0)
          assertExpected(spans, TraceForestExpectation.empty)
        }
      }
  }

}
