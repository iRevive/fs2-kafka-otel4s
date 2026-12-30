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

import cats.arrow.FunctionK
import cats.effect.{Deferred, IO, Ref, Temporal}
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.KafkaTelemetryTestSupport
import fs2.kafka.otel4s.trace.KafkaTracer
import fs2.kafka.otel4s.trace.internal.TraceOperation
import org.typelevel.otel4s.context.ContextManager
import io.opentelemetry.sdk.trace.samplers.Sampler
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{
  SpanExpectation,
  StatusExpectation,
  TraceExpectation,
  TraceForestExpectation
}
import org.typelevel.otel4s.trace.Tracer
import org.typelevel.otel4s.metrics.BucketBoundaries
import org.typelevel.otel4s.oteljava.context.Context
import io.opentelemetry.api.baggage.Baggage

import scala.concurrent.duration._

final class MessagingMetricsSuite extends KafkaTelemetryTestSupport {
  private val dimensions = MetricDimensions(destination = Some("orders"), consumerGroup = Some("workers"))
  private val base = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.destination.name", "orders"),
    Attribute("messaging.consumer.group.name", "workers")
  )

  private def temporal(state: Ref[IO, (FiniteDuration, FiniteDuration)]): Temporal[IO] =
    TestTemporal(state.get.map(_._1), state.get.map(_._2))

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

  test("process records success duration independently of tracing") {
    operationDuration(KafkaOperation.Process, "process", None, "messaging.process.duration", "success")
  }

  test("process records failure duration independently of tracing") {
    operationDuration(KafkaOperation.Process, "process", None, "messaging.process.duration", "failure")
  }

  test("process records cancellation duration independently of tracing") {
    operationDuration(KafkaOperation.Process, "process", None, "messaging.process.duration", "cancellation")
  }

  test("send records success duration independently of tracing") {
    operationDuration(KafkaOperation.Send, "send", Some("send"), "messaging.client.operation.duration", "success")
  }

  test("commit records success duration independently of tracing") {
    operationDuration(KafkaOperation.Commit, "commit", Some("settle"), "messaging.client.operation.duration", "success")
  }

  private def operationDuration(
      operation: KafkaOperation,
      operationName: String,
      operationTypeName: Option[String],
      metricName: String,
      outcome: String
  ): IO[Unit] = {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val failure = new IllegalStateException("business failure")
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter)
        started <- Deferred[IO, Unit]
        work = state.set((1.second, 12125.millis)) *> started.complete(()) *> (outcome match {
          case "failure"      => IO.raiseError[Int](failure)
          case "cancellation" => IO.never[Int]
          case _              => IO.pure(42)
        })
        fiber <- OperationLifecycle
          .run(metrics.observer[Int](operation, _ => Some(dimensions)))(
            work
          )(using temporal(state))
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
            2.125
          )
        )
        assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.client.sent.messages")))
        assert(!MetricExpectations.exists(collected, MetricExpectation.name("messaging.client.consumed.messages")))
      }
    }
  }

  test("delivery and per-record attempts are independent events, including failed attempts and empty deliveries") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter)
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
        metrics <- MessagingMetrics.create(meter)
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
        metrics <- MessagingMetrics.create(meter)
        calls <- Ref.of[IO, Int](0)
        await <- OperationLifecycle.deferred(metrics.observer[Int](KafkaOperation.Send, _ => Some(dimensions)))(
          IO.pure(calls.updateAndGet(_ + 1))
        )(using temporal(state))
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

  test("concurrent timed awaits emit only the winning failure, preserving a slower caller's successful result") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val failure = new IllegalArgumentException("first completion")
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter)
        calls <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        gate <- Deferred[IO, Unit]
        work = calls.getAndUpdate(_ + 1).flatMap {
          case 0 => started.complete(()) *> gate.get.as(42)
          case _ => state.set((1.second, 12.seconds)) *> IO.raiseError[Int](failure)
        }
        await <- OperationLifecycle.deferred(metrics.observer[Int](KafkaOperation.Send, _ => Some(dimensions)))(
          IO.pure(work)
        )(using temporal(state))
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

  private def traceObserver(testkit: OtelJavaTestkit[IO], tracer: Tracer[IO]): OperationObserver[IO, Int] = {
    implicit val contextManager: ContextManager[IO] = testkit.contextManager
    TraceOperation.observer[IO, Int](
      tracer.spanBuilder("process orders"),
      KafkaTracer.Config.Defaults.spanFinalizationStrategy
    )
  }

  test("success keeps monotonic metric duration independent of wall-clock span end with sampled tracing") {
    clockBoundaries(sampled = true, outcome = "success")
  }

  test("failure keeps monotonic metric duration independent of wall-clock span end with sampled tracing") {
    clockBoundaries(sampled = true, outcome = "failure")
  }

  test("cancellation keeps monotonic metric duration independent of wall-clock span end with sampled tracing") {
    clockBoundaries(sampled = true, outcome = "cancellation")
  }

  test("failure keeps monotonic metric duration independent of wall-clock span end with unsampled tracing") {
    clockBoundaries(sampled = false, outcome = "failure")
  }

  private def clockBoundaries(sampled: Boolean, outcome: String): IO[Unit] = {
    OtelJavaTestkit
      .inMemory[IO](
        _.addTracerProviderCustomizer(_.setSampler(if (sampled) Sampler.alwaysOn() else Sampler.alwaysOff()))
      )
      .use { testkit =>
        for {
          state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
          meter <- testkit.meterProvider.get("fs2.kafka")
          tracer <- testkit.tracerProvider.get("fs2.kafka")
          metrics <- MessagingMetrics.create(meter)
          observer = traceObserver(testkit, tracer).followedBy(
            metrics.observer[Int](KafkaOperation.Process, _ => Some(dimensions))
          )
          started <- Deferred[IO, Unit]
          work = state.set((1.second, 12.seconds)) *> started.complete(()) *> (outcome match {
            case "failure"      => IO.raiseError[Int](new IllegalArgumentException("failed"))
            case "cancellation" => IO.never[Int]
            case _              => IO.pure(42)
          })
          fiber <- OperationLifecycle
            .run(observer)(work)(using temporal(state))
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
          assertSpans(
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

  test("throwing trace result attributes retain the successful metric and finalize only once") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      implicit val cm: ContextManager[IO] = testkit.contextManager
      val failure = new IllegalStateException("result attributes")
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        meter <- testkit.meterProvider.get("fs2.kafka")
        tracer <- testkit.tracerProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter)
        observer = TraceOperation
          .resultObserver[IO, Int](
            tracer.spanBuilder("send orders"),
            KafkaTracer.Config.Defaults.spanFinalizationStrategy,
            _ => throw failure
          )
          .followedBy(metrics.observer[Int](KafkaOperation.Send, _ => Some(dimensions)))
        await <- OperationLifecycle.deferred(observer)(IO.pure(IO.pure(42)))(using temporal(state))
        _ <- state.set((102.seconds, 12.seconds))
        first <- await.attempt
        second <- await
        spans <- testkit.finishedSpans
        collected <- testkit.collectMetrics
      } yield {
        assertEquals(first, Left(failure))
        assertEquals(second, 42)
        assertSpans(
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
        metrics <- MessagingMetrics.create(meter)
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
            IO.pure(ObservedOperation(FunctionK.id[IO], _ => observe("observer")))
        }
        observers = traceObserver(testkit, tracer)
          .followedBy(metrics.observer[Int](KafkaOperation.Process, _ => Some(dimensions)))
          .followedBy(contextObserver)
        await <- testkit.contextManager.scope(submission)(
          OperationLifecycle
            .deferred(observers)(IO.pure(IO.pure(42)))(using temporal(state))
        )
        _ <- state.set((102.seconds, 12.seconds))
        _ <- testkit.contextManager.scope(caller)((await *> observe("caller-restored")).start.flatMap(_.joinWithNever))
        spans <- testkit.finishedSpans
        collected <- testkit.collectMetrics
      } yield {
        assertSpans(
          spans,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation
                .internal("process orders")
                .scopeName("fs2.kafka")
                .startTimestamp(100.seconds)
                .endTimestamp(102.seconds),
              TraceExpectation.leaf(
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
}
