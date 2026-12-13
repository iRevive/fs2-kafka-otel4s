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

import cats.Applicative
import cats.effect.{Clock, IO, Ref, Resource}
import cats.syntax.all._
import scala.concurrent.duration._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.internal.TraceOperation
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.trace.Tracer
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.trace.{EventExpectation, SpanExpectation, TraceForestExpectation}

final class TraceOperationSuite extends KafkaTracingTestSupport {
  private val failure = new IllegalStateException("finalizer")
  private def throwingGuard: Boolean = throw failure
  private def strategy(guard: Boolean): SpanFinalization.Strategy =
    if (guard) { case _ if throwingGuard => SpanFinalization.addAttributes(Attributes.empty) }
    else { case _ => throw failure }

  for (
    guard <- List(true, false);
    outcome <- List(
      Resource.ExitCase.Succeeded,
      Resource.ExitCase.Errored(new RuntimeException("work")),
      Resource.ExitCase.Canceled
    )
  ) {
    test(s"a throwing strategy ${if (guard) "guard" else "body"} cannot skip span end: $outcome") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val cm: ContextManager[IO] = kit.contextManager
        for {
          tracer <- kit.tracerProvider.get("test")
          result <- {
            implicit val t: Tracer[IO] = tracer
            OperationObserver
              .resource(TraceOperation.observer[IO, Unit](tracer.spanBuilder("operation"), strategy(guard)))
              .allocatedCase
              .flatMap { case (_, release) => release(outcome).attempt }
          }
          spans <- kit.finishedSpans
        } yield {
          assertEquals(result, Left(failure))
          assertExpected(spans, TraceForestExpectation.unordered(root(SpanExpectation.internal("operation"))))
        }
      }
    }
  }

  test("a throwing strategy cannot leak a span during observer acquisition unwinding") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        tracer <- kit.tracerProvider.get("test")
        _ <- {
          implicit val t: Tracer[IO] = tracer
          val other = new OperationObserver[IO, Unit] {
            def start(time: OperationStart): Resource[IO, ObservedOperation[IO, Unit]] =
              Resource.eval(IO.raiseError(new RuntimeException("acquisition")))
          }
          OperationLifecycle
            .run(
              OperationObserver.resource(
                TraceOperation.observer[IO, Unit](tracer.spanBuilder("operation"), strategy(false)).followedBy(other)
              )
            )(IO.unit)
            .attempt
        }
        spans <- kit.finishedSpans
      } yield assertExpected(spans, TraceForestExpectation.unordered(root(SpanExpectation.internal("operation"))))
    }
  }

  test("a throwing result annotator cannot skip span end") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        tracer <- kit.tracerProvider.get("test")
        result <- {
          implicit val t: Tracer[IO] = tracer
          OperationLifecycle
            .run(
              OperationObserver.resource(
                TraceOperation.resultObserver[IO, Int](
                  tracer.spanBuilder("operation"),
                  PartialFunction.empty,
                  _ => throw failure
                )
              )
            )(IO.pure(42))
            .attempt
        }
        spans <- kit.finishedSpans
      } yield {
        assertEquals(result, Left(failure))
        assertExpected(spans, TraceForestExpectation.unordered(root(SpanExpectation.internal("operation"))))
      }
    }
  }
  test("event observation time is independent of the frozen operation completion time") {
    val observed = new java.util.concurrent.atomic.AtomicLong(200.seconds.toNanos)
    val backendClock = new io.opentelemetry.sdk.common.Clock {
      def now(): Long = observed.get()
      def nanoTime(): Long = observed.get()
    }
    OtelJavaTestkit.inMemory[IO](_.addTracerProviderCustomizer(_.setClock(backendClock))).use { kit =>
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        now <- Ref.of[IO, FiniteDuration](10.seconds)
        clock = new Clock[IO] {
          def applicative: Applicative[IO] = Applicative[IO]
          def realTime: IO[FiniteDuration] = IO.pure(100.seconds)
          def monotonic: IO[FiniteDuration] = now.get
        }
        tracer <- kit.tracerProvider.get("test")
        result <- {
          implicit val t: Tracer[IO] = tracer
          val updates: SpanFinalization.Strategy = { case outcome: Resource.ExitCase.Errored =>
            KafkaTracer.Config.Defaults.spanFinalizationStrategy(outcome) |+| SpanFinalization.addEvent("completed")
          }
          val slow = new OperationObserver[IO, Int] {
            def start(time: OperationStart): Resource[IO, ObservedOperation[IO, Int]] =
              Resource.pure(
                ObservedOperation(
                  cats.arrow.FunctionK.id[IO],
                  _ => now.set(100.seconds) *> IO(observed.set(300.seconds.toNanos))
                )
              )
          }
          OperationLifecycle
            .run(
              OperationObserver.resource(
                TraceOperation.observer[IO, Int](tracer.spanBuilder("operation"), updates).followedBy(slow)
              )(implicitly, clock)
            )(now.set(12.seconds) *> IO.raiseError[Int](failure))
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
            io.opentelemetry.sdk.trace.samplers.Sampler.alwaysOff()
          )
        )
      )
      .use { kit =>
        implicit val cm: ContextManager[IO] = kit.contextManager
        val renders = new java.util.concurrent.atomic.AtomicInteger(0)
        val error = new IllegalStateException("work") {
          override def printStackTrace(writer: java.io.PrintWriter): Unit = {
            renders.incrementAndGet()
            super.printStackTrace(writer)
          }
        }
        for {
          tracer <- kit.tracerProvider.get("test")
          result <- {
            implicit val t: Tracer[IO] = tracer
            OperationLifecycle
              .run(
                OperationObserver.resource(
                  TraceOperation.observer[IO, Int](
                    tracer.spanBuilder("operation"),
                    KafkaTracer.Config.Defaults.spanFinalizationStrategy
                  )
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
