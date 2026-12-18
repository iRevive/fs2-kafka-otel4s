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
import fs2.{Pipe, Stream}
import fs2.kafka._
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.metrics.syntax._
import fs2.kafka.otel4s.syntax._
import fs2.kafka.otel4s.trace.{ConsumerMetadata, KafkaTracingTestSupport}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}

import scala.concurrent.duration._

final class ConsumerCommitBatchingSuite extends KafkaTracingTestSupport {
  private val attributes = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.operation.name", "commit"),
    Attribute("messaging.operation.type", "settle"),
    Attribute("messaging.consumer.group.name", "workers")
  )

  for (metricsOnly <- List(true, false); enabled <- List(true, false)) {
    test(s"batched commits retain committers and highest offsets: metricsOnly=$metricsOnly enabled=$enabled") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        for {
          pipe <- commitPipe(kit, metricsOnly, enabled)
          seen <- Ref.of[IO, Vector[(String, Long)]](Vector.empty)
          first = KafkaCommitter[IO](
            offsets => seen.update(_ :+ ("first" -> offsets.valuesIterator.next().offset())),
            IO.raiseError(new AssertionError("unexpected committer metadata lookup"))
          )
          second = KafkaCommitter[IO](
            offsets => seen.update(_ :+ ("second" -> offsets.valuesIterator.next().offset())),
            IO.raiseError(new AssertionError("unexpected committer metadata lookup"))
          )
          _ <- Stream.empty.covary[IO].through(pipe).compile.drain
          _ <- Stream
            .emits(
              List(offset(1L, first), offset(3L, first), offset(2L, second), offset(7L, second), offset(9L, first))
            )
            .covary[IO]
            .through(pipe)
            .compile
            .drain
          committed <- seen.get
          spans <- kit.finishedSpans
          metrics <- kit.collectMetrics
        } yield {
          assertEquals(committed.sorted, Vector("first" -> 3L, "first" -> 9L, "second" -> 7L))
          val expected = root(SpanExpectation.client("commit orders"))
          assertExpected(
            spans,
            if (enabled && !metricsOnly) TraceForestExpectation.unordered(expected, expected, expected)
            else TraceForestExpectation.empty
          )
          assertEquals(
            MetricExpectations.checkAll(
              metrics,
              if (enabled) List(duration(3L, Attributes.empty)) else Nil
            ),
            Right(())
          )
        }
      }
    }
  }

  for (metricsOnly <- List(true, false); cancel <- List(true, false)) {
    test(s"batched commit failure or cancellation stops the pipe: metricsOnly=$metricsOnly cancel=$cancel") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        val failure = new IllegalStateException("commit failed")
        val errorAttributes =
          Attributes(Attribute("error.type", if (cancel) "canceled" else "java.lang.IllegalStateException"))
        for {
          pipe <- commitPipe(kit, metricsOnly, enabled = true)
          calls <- Ref.of[IO, Int](0)
          committer = KafkaCommitter[IO](
            _ => calls.update(_ + 1) *> (if (cancel) IO.canceled *> IO.never[Unit] else IO.raiseError[Unit](failure)),
            IO.raiseError(new AssertionError("unexpected committer metadata lookup"))
          )
          fiber <- Stream
            .emits(List(1L, 2L, 3L, 4L, 5L).map(offset(_, committer)))
            .covary[IO]
            .through(pipe)
            .compile
            .drain
            .attempt
            .start
          outcome <- fiber.join
          result <- outcome match {
            case Outcome.Succeeded(value) => value.map(Some(_))
            case _                        => IO.pure(None)
          }
          count <- calls.get
          spans <- kit.finishedSpans
          metrics <- kit.collectMetrics
        } yield {
          assertEquals(count, 1)
          if (cancel) assertEquals(outcome, Outcome.Canceled[IO, Throwable, Either[Throwable, Unit]]())
          else assertEquals(result, Some(Left(failure)))
          assertExpected(
            spans,
            if (metricsOnly) TraceForestExpectation.empty
            else
              TraceForestExpectation.unordered(
                root(
                  SpanExpectation
                    .client("commit orders")
                    .status(StatusExpectation.error)
                    .attributesSubset(errorAttributes)
                )
              )
          )
          assertEquals(MetricExpectations.checkAll(metrics, List(duration(1L, errorAttributes))), Right(()))
        }
      }
    }
  }

  private def commitPipe(
      kit: OtelJavaTestkit[IO],
      metricsOnly: Boolean,
      enabled: Boolean
  ): IO[Pipe[IO, CommittableOffset[IO], Unit]] = {
    implicit val mp: MeterProvider[IO] = kit.meterProvider
    val config =
      if (enabled) KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))
      else KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withoutCommits
    if (metricsOnly)
      KafkaMetrics
        .create[IO](config)
        .map(_.consumerMetrics(Some("workers")).commitBatchWithin(4, 1.second))
    else {
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val telemetryConfig = KafkaTelemetry.Config.default(config)
      val metadata = new ConsumerMetadata.Provider[IO] {
        def get: IO[ConsumerMetadata] =
          if (enabled) IO.pure(ConsumerMetadata(None, Some("workers")))
          else IO.raiseError(new AssertionError("disabled signals resolved metadata"))
      }
      KafkaTelemetry
        .create[IO](if (enabled) telemetryConfig else telemetryConfig.withoutTracing)
        .map(_.consumerTelemetry(metadata).commitBatchWithin(4, 1.second))
    }
  }

  private def offset(value: Long, committer: KafkaCommitter[IO]): CommittableOffset[IO] =
    CommittableOffset[IO](new TopicPartition("orders", 0), new OffsetAndMetadata(value), committer)

  private def duration(count: Long, extra: Attributes): MetricExpectation =
    MetricExpectation
      .histogram("messaging.client.operation.duration")
      .exactlyPoints(PointExpectation.histogram.count(count).attributesExact(attributes ++ extra))
}
