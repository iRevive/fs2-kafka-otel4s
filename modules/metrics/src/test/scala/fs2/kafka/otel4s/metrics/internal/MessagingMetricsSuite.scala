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

package fs2.kafka.otel4s.metrics.internal

import cats.Applicative
import cats.effect.{Deferred, IO, Ref, Resource, Temporal}
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.KafkaTracingTestSupport
import fs2.kafka.otel4s.trace.KafkaTracer
import fs2.kafka.otel4s.trace.internal.TraceOperation
import org.typelevel.otel4s.context.ContextManager
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.trace.samplers.Sampler
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}
import org.typelevel.otel4s.trace.{StatusCode, Tracer}
import org.typelevel.otel4s.metrics.BucketBoundaries
import org.typelevel.otel4s.oteljava.context.Context
import io.opentelemetry.api.baggage.Baggage

import scala.concurrent.duration._

final class MessagingMetricsSuite extends KafkaTracingTestSupport {
  private val dimensions = MetricDimensions(destination = Some("orders"), consumerGroup = Some("workers"))
  private val base = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.destination.name", "orders"),
    Attribute("messaging.consumer.group.name", "workers")
  )

  private def temporal(state: Ref[IO, (FiniteDuration, FiniteDuration)]): Temporal[IO] =
    TestTemporal(state.get.map(_._1), state.get.map(_._2))

  private def assertMetrics(metrics: List[MetricData], expected: MetricExpectation*): Unit =
    MetricExpectations.checkAll(metrics, expected.toList) match {
      case Right(_)         => ()
      case Left(mismatches) => fail(MetricExpectations.format(mismatches))
    }

  private def duration(name: String, attributes: Attributes, seconds: Double, count: Long = 1): MetricExpectation =
    MetricExpectation
      .histogram(name)
      .unit("s")
      .scopeName("fs2.kafka")
      .exactlyPoints(
        PointExpectation.histogram
          .count(count)
          .sum(seconds)
          .boundaries(BucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10))
          .attributesExact(attributes)
      )

  for {
    (operation, operationName, operationTypeName, metricName) <- List(
      (KafkaOperation.Process, "process", None, "messaging.process.duration"),
      (KafkaOperation.Send, "send", Some("send"), "messaging.client.operation.duration"),
      (KafkaOperation.Commit, "commit", Some("settle"), "messaging.client.operation.duration")
    )
    outcome <- List("success", "failure", "cancellation")
  } {
    test(s"$operation records the shared $outcome duration independently of tracing") {
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val failure = new IllegalStateException("business failure")
        for {
          state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
          meter <- testkit.meterProvider.get("fs2.kafka")
          metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
          started <- Deferred[IO, Unit]
          work = state.set((1.second, 12.seconds)) *> started.complete(()) *> (outcome match {
            case "failure"      => IO.raiseError[Int](failure)
            case "cancellation" => IO.never[Int]
            case _              => IO.pure(42)
          })
          fiber <- OperationLifecycle
            .run(metrics.observer[Int](operation, _ => dimensions))(
              work
            )(temporal(state))
            .attempt
            .start
          _ <- started.get
          _ <- if (outcome == "cancellation") fiber.cancel else IO.unit
          result <- fiber.join
          collected <- testkit.collectMetrics
        } yield {
          if (outcome == "cancellation") assert(result.isCanceled)
          val error = outcome match {
            case "failure"      => Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
            case "cancellation" => Attributes(Attribute("error.type", "canceled"))
            case _              => Attributes.empty
          }
          val operationType =
            operationTypeName.fold(Attributes.empty)(value => Attributes(Attribute("messaging.operation.type", value)))
          assertMetrics(
            collected,
            duration(
              metricName,
              base ++ Attributes(Attribute("messaging.operation.name", operationName)) ++ operationType ++ error,
              2.0
            )
          )
          assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.client.sent.messages")))
          assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.client.consumed.messages")))
        }
      }
    }
  }

  test("delivery and per-record attempts are independent events, including failed attempts and empty deliveries") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
        _ <- metrics.delivered(dimensions, 3)
        _ <- metrics.delivered(dimensions, 0)
        _ <- metrics.sent(dimensions.copy(consumerGroup = None), None)
        _ <- metrics.sent(dimensions.copy(consumerGroup = None), Some(new IllegalArgumentException("failed attempt")))
        collected <- testkit.collectMetrics
      } yield {
        val sendBase = Attributes(
          Attribute("messaging.system.name", "kafka"),
          Attribute("messaging.destination.name", "orders"),
          Attribute("messaging.operation.name", "send")
        )
        assertMetrics(
          collected,
          MetricExpectation
            .sum[Long]("messaging.client.consumed.messages")
            .unit("{message}")
            .exactlyPoints(
              PointExpectation
                .numeric(3L)
                .attributesExact(base ++ Attributes(Attribute("messaging.operation.name", "poll")))
            ),
          MetricExpectation
            .sum[Long]("messaging.client.sent.messages")
            .unit("{message}")
            .exactlyPoints(
              PointExpectation.numeric(1L).attributesExact(sendBase),
              PointExpectation
                .numeric(1L)
                .attributesExact(sendBase ++ Attributes(Attribute("error.type", "java.lang.IllegalArgumentException")))
            )
        )
        assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.process.duration")))
        assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.client.operation.duration")))
      }
    }
  }

  test("templates suppress concrete destinations and partition labels; server port requires an address") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
        _ <- metrics.delivered(
          MetricDimensions(Some("tenant-123"), Some("tenant-{id}"), Some("2"), serverPort = Some(9092)),
          1
        )
        _ <- metrics.delivered(
          MetricDimensions(
            destination = Some("orders"),
            partition = Some("0"),
            serverAddress = Some("broker"),
            serverPort = Some(9092)
          ),
          1
        )
        collected <- testkit.collectMetrics
      } yield assertMetrics(
        collected,
        MetricExpectation
          .sum[Long]("messaging.client.consumed.messages")
          .exactlyPoints(
            PointExpectation
              .numeric(1L)
              .attributesExact(
                Attribute("messaging.system.name", "kafka"),
                Attribute("messaging.operation.name", "poll"),
                Attribute("messaging.destination.template", "tenant-{id}")
              ),
            PointExpectation
              .numeric(1L)
              .attributesExact(
                Attribute("messaging.system.name", "kafka"),
                Attribute("messaging.operation.name", "poll"),
                Attribute("messaging.destination.name", "orders"),
                Attribute("messaging.destination.partition.id", "0"),
                Attribute("server.address", "broker"),
                Attribute("server.port", 9092L)
              )
          )
      )
    }
  }

  test("deferred logical sends include delayed awaiting, count duration once, and do not estimate attempts") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
        calls <- Ref.of[IO, Int](0)
        await <- OperationLifecycle.deferred(metrics.observer[Int](KafkaOperation.Send, _ => dimensions))(
          IO.pure(calls.updateAndGet(_ + 1))
        )(temporal(state))
        before <- testkit.collectMetrics
        _ <- IO(
          assert(!MetricExpectations.exists(before, MetricExpectation.name("messaging.client.operation.duration")))
        )
        _ <- state.set((1000.seconds, 15.seconds))
        first <- await
        _ <- state.set((1000.seconds, 50.seconds))
        second <- await
        collected <- testkit.collectMetrics
      } yield {
        assertEquals((first, second), (1, 2))
        assertMetrics(
          collected,
          duration(
            "messaging.client.operation.duration",
            base ++ Attributes(
              Attribute("messaging.operation.name", "send"),
              Attribute("messaging.operation.type", "send")
            ),
            5.0
          )
        )
        assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.client.sent.messages")))
      }
    }
  }

  for (diagnosticFails <- List(false, true)) {
    test(
      s"measurement failures are not retried and diagnostics cannot replace business outcomes: diagnosticFails=$diagnosticFails"
    ) {
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val recordingFailure = new RuntimeException("recorded, then failed")
        val businessFailure = new IllegalStateException("business failure")
        for {
          state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
          enabled <- Ref.of[IO, Boolean](false)
          attempts <- Ref.of[IO, Int](0)
          reports <- Ref.of[IO, Int](0)
          meter <- testkit.meterProvider.get("fs2.kafka")
          lift = new cats.mtl.LiftValue[IO, IO] {
            def applicativeF: Applicative[IO] = Applicative[IO]
            def applicativeG: Applicative[IO] = Applicative[IO]
            def apply[A](fa: IO[A]): IO[A] = fa.flatMap { value =>
              // Preserve enablement queries and instrument creation; fail only after a Unit-valued write.
              enabled.get.flatMap {
                case true if value == () => attempts.update(_ + 1) *> IO.raiseError[A](recordingFailure)
                case _                   => IO.pure(value)
              }
            }
          }
          lifted = meter.liftTo[IO](implicitly, implicitly, lift)
          metrics <- MessagingMetrics.create(
            lifted,
            _ =>
              reports.update(_ + 1) *> (
                if (diagnosticFails) IO.raiseError[Unit](new RuntimeException("diagnostic failure")) else IO.unit
              )
          )
          _ <- enabled.set(true)
          observer = metrics.observer[Int](KafkaOperation.Process, _ => dimensions)
          first <- OperationLifecycle.run(observer)(
            state.set((1.second, 12.seconds)).as(42)
          )(temporal(state))
          failed <- OperationLifecycle
            .run(observer)(
              state.set((1.second, 14.seconds)) *> IO.raiseError[Int](businessFailure)
            )(temporal(state))
            .attempt
          attemptCount <- attempts.get
          reportCount <- reports.get
          collected <- testkit.collectMetrics
        } yield {
          assertEquals(first, 42)
          assertEquals(failed, Left(businessFailure))
          assertEquals((attemptCount, reportCount), (2, 2))
          val processBase = base ++ Attributes(Attribute("messaging.operation.name", "process"))
          assertMetrics(
            collected,
            MetricExpectation
              .histogram("messaging.process.duration")
              .exactlyPoints(
                PointExpectation.histogram.count(1).sum(2.0).attributesExact(processBase),
                PointExpectation.histogram
                  .count(1)
                  .sum(2.0)
                  .attributesExact(
                    processBase ++ Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
                  )
              )
          )
        }
      }
    }
  }

  test("concurrent timed awaits emit only the winning failure, preserving a slower caller's successful result") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val failure = new IllegalArgumentException("first completion")
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter, _ => IO.unit)
        calls <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        gate <- Deferred[IO, Unit]
        work = calls.getAndUpdate(_ + 1).flatMap {
          case 0 => started.complete(()) *> gate.get.as(42)
          case _ => state.set((1.second, 12.seconds)) *> IO.raiseError[Int](failure)
        }
        await <- OperationLifecycle.deferred(metrics.observer[Int](KafkaOperation.Send, _ => dimensions))(
          IO.pure(work)
        )(temporal(state))
        slow <- await.start
        _ <- started.get
        fast <- await.attempt
        _ <- state.set((1.second, 15.seconds))
        _ <- gate.complete(())
        result <- slow.joinWithNever
        collected <- testkit.collectMetrics
      } yield {
        assertEquals(fast, Left(failure))
        assertEquals(result, 42)
        assertMetrics(
          collected,
          duration(
            "messaging.client.operation.duration",
            base ++ Attributes(
              Attribute("messaging.operation.name", "send"),
              Attribute("messaging.operation.type", "send"),
              Attribute("error.type", "java.lang.IllegalArgumentException")
            ),
            2.0
          )
        )
      }
    }
  }

  // Feasibility prototype: manual span ownership through public otel4s APIs. It does not interpret opaque
  // SpanFinalizer.Strategy values or change the current KafkaTracer customization contract.
  private def traceObserver(testkit: OtelJavaTestkit[IO], tracer: Tracer[IO]): OperationObserver[IO, Int] =
    new OperationObserver[IO, Int] {
      def start(time: OperationStart): IO[ObservedOperation[IO, Int]] =
        tracer.spanBuilder("process orders").withStartTimestamp(time.epoch).build.startUnmanaged.flatMap { span =>
          tracer.childScope(span.context)(testkit.contextManager.captureScope).map { restore =>
            ObservedOperation(
              restore,
              completion => {
                val update = completion.outcome match {
                  case Resource.ExitCase.Succeeded      => IO.unit
                  case Resource.ExitCase.Errored(error) =>
                    span.recordException(error) *> span.addAttribute(
                      Attribute("error.type", OperationOutcome.failureType(error))
                    ) *> span.setStatus(StatusCode.Error)
                  case Resource.ExitCase.Canceled =>
                    span.addAttribute(Attribute("error.type", "canceled")) *> span.setStatus(StatusCode.Error)
                }
                update.guarantee(span.end(completion.time.end))
              }
            )
          }
        }
    }

  for {
    sampled <- List(true, false)
    outcome <- List("success", "failure", "cancellation")
  } {
    test(s"wall-clock span end and monotonic histogram duration for $outcome with sampled=$sampled") {
      OtelJavaTestkit
        .inMemory[IO](
          _.addTracerProviderCustomizer(_.setSampler(if (sampled) Sampler.alwaysOn() else Sampler.alwaysOff()))
        )
        .use { testkit =>
          for {
            state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
            meter <- testkit.meterProvider.get("fs2.kafka")
            tracer <- testkit.tracerProvider.get("fs2.kafka")
            metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
            observer = traceObserver(testkit, tracer).followedBy(
              metrics.observer[Int](KafkaOperation.Process, _ => dimensions)
            )
            started <- Deferred[IO, Unit]
            work = state.set((1.second, 12.seconds)) *> started.complete(()) *> (outcome match {
              case "failure"      => IO.raiseError[Int](new IllegalArgumentException("failed"))
              case "cancellation" => IO.never[Int]
              case _              => IO.pure(42)
            })
            fiber <- OperationLifecycle
              .run(observer)(work)(temporal(state))
              .attempt
              .start
            _ <- started.get
            _ <- if (outcome == "cancellation") fiber.cancel else IO.unit
            _ <- fiber.join
            spans <- testkit.finishedSpans
            collected <- testkit.collectMetrics
          } yield {
            val error = outcome match {
              case "failure"      => Attributes(Attribute("error.type", "java.lang.IllegalArgumentException"))
              case "cancellation" => Attributes(Attribute("error.type", "canceled"))
              case _              => Attributes.empty
            }
            assertExpected(
              spans,
              if (sampled)
                TraceForestExpectation.unordered(
                  root(
                    SpanExpectation
                      .internal("process orders")
                      .scopeName("fs2.kafka")
                      .status(if (outcome == "success") StatusExpectation.unset else StatusExpectation.error)
                      .attributesExact(error)
                      .startTimestamp(100.seconds)
                      .endTimestamp(1.second)
                  )
                )
              else TraceForestExpectation.empty
            )
            assertMetrics(
              collected,
              duration(
                "messaging.process.duration",
                base ++ Attributes(Attribute("messaging.operation.name", "process")) ++ error,
                2.0
              )
            )
          }
        }
    }
  }

  test("throwing trace result attributes retain the successful metric and finalize only once") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      implicit val cm: ContextManager[IO] = testkit.contextManager
      val failure = new IllegalStateException("result attributes")
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        tracer <- testkit.tracerProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
        observer = TraceOperation
          .resultObserver[IO, Int](
            tracer.spanBuilder("send orders"),
            KafkaTracer.Config.Defaults.spanFinalizationStrategy,
            _ => throw failure
          )
          .followedBy(metrics.observer[Int](KafkaOperation.Send, _ => dimensions))
        await <- OperationLifecycle.deferred(observer)(IO.pure(IO.pure(42)))(temporal(state))
        _ <- state.set((102.seconds, 12.seconds))
        first <- await.attempt
        second <- await
        spans <- testkit.finishedSpans
        collected <- testkit.collectMetrics
      } yield {
        assertEquals(first, Left(failure))
        assertEquals(second, 42)
        assertExpected(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation
                .internal("send orders")
                .status(StatusExpectation.unset)
                .eventCount(0)
                .startTimestamp(100.seconds)
                .endTimestamp(102.seconds)
            )
          )
        )
        assertMetrics(
          collected,
          duration(
            "messaging.client.operation.duration",
            base ++ Attributes(
              Attribute("messaging.operation.name", "send"),
              Attribute("messaging.operation.type", "send")
            ),
            2.0
          )
        )
      }
    }
  }

  test("deferred composite observers retain baggage/custom values and restore the awaiting fiber's context") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        tracer <- testkit.tracerProvider.get("fs2.kafka")
        app <- testkit.tracerProvider.get("app")
        key <- Context.Key.unique[IO, String]("custom")
        metrics <- MessagingMetrics.create(meter, error => IO.raiseError[Unit](error))
        current <- testkit.contextManager.current
        submission = Context
          .wrap(Baggage.builder().put("tenant", "submission").build().storeInContext(current.underlying))
          .updated(key, "submission")
        caller = Context
          .wrap(Baggage.builder().put("tenant", "caller").build().storeInContext(current.underlying))
          .updated(key, "caller")
        observe = (name: String) =>
          testkit.contextManager.current.flatMap { context =>
            app
              .spanBuilder(name)
              .addAttributes(
                Attribute(
                  "test.baggage",
                  Option(Baggage.fromContext(context.underlying).getEntryValue("tenant")).getOrElse("")
                ),
                Attribute("test.custom", context.get(key).getOrElse(""))
              )
              .build
              .surround(IO.unit)
          }
        contextObserver = new OperationObserver[IO, Int] {
          def start(time: OperationStart): IO[ObservedOperation[IO, Int]] =
            IO.pure(ObservedOperation(cats.arrow.FunctionK.id[IO], _ => observe("observer")))
        }
        observers = traceObserver(testkit, tracer)
          .followedBy(metrics.observer[Int](KafkaOperation.Process, _ => dimensions))
          .followedBy(contextObserver)
        await <- testkit.contextManager.scope(submission)(
          OperationLifecycle
            .deferred(observers)(IO.pure(IO.pure(42)))(temporal(state))
        )
        _ <- state.set((102.seconds, 12.seconds))
        _ <- testkit.contextManager.scope(caller)((await *> observe("caller-restored")).start.flatMap(_.joinWithNever))
        spans <- testkit.finishedSpans
        collected <- testkit.collectMetrics
      } yield {
        assertExpected(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation
                .internal("process orders")
                .scopeName("fs2.kafka")
                .startTimestamp(100.seconds)
                .endTimestamp(102.seconds),
              org.typelevel.otel4s.oteljava.testkit.trace.TraceExpectation.leaf(
                SpanExpectation
                  .internal("observer")
                  .scopeName("app")
                  .attributesExact(Attribute("test.baggage", "submission"), Attribute("test.custom", "submission"))
              )
            ),
            root(
              SpanExpectation
                .internal("caller-restored")
                .scopeName("app")
                .attributesExact(Attribute("test.baggage", "caller"), Attribute("test.custom", "caller"))
            )
          )
        )
        assertMetrics(
          collected,
          duration(
            "messaging.process.duration",
            base ++ Attributes(Attribute("messaging.operation.name", "process")),
            2.0
          )
        )
      }
    }
  }
  test("synchronous metric write construction errors are contained and diagnosed once") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val enabled = new java.util.concurrent.atomic.AtomicBoolean(false)
      val failure = new IllegalStateException("write construction")
      val lift = new cats.mtl.LiftValue[IO, IO] {
        def applicativeF: Applicative[IO] = Applicative[IO]
        def applicativeG: Applicative[IO] = Applicative[IO]
        def apply[A](fa: IO[A]): IO[A] = if (enabled.get()) throw failure else fa
      }
      for {
        reports <- Ref.of[IO, List[Throwable]](Nil)
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter.liftTo[IO](implicitly, implicitly, lift), e => reports.update(e :: _))
        _ <- IO(enabled.set(true))
        result <- OperationLifecycle.run(metrics.observer[Int](KafkaOperation.Process, _ => dimensions))(IO.pure(42))
        reported <- reports.get
        data <- testkit.collectMetrics
      } yield {
        assertEquals(result, 42)
        assertEquals(reported, List(failure))
        assertMetrics(data)
      }
    }
  }

}
