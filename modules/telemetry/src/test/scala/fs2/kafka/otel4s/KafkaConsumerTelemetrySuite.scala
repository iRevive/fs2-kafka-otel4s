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
import fs2.Stream
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.internal.StubKafkaConsumer
import fs2.kafka.otel4s.syntax._
import fs2.kafka.otel4s.trace.ConsumerMetadata
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}
import scala.concurrent.duration._

final class KafkaConsumerTelemetrySuite extends KafkaTelemetryTestSupport {
  test("chunk syntax counts delivery once and commits after successful processing") {
    checkManaged("chunk")
  }
  test("record syntax processes each record and commits the highest offset once") {
    checkManaged("record")
  }
  test("records syntax emits handler values without committing") {
    checkManaged("records")
  }
  test("handler failure counts delivery and skips committing") {
    checkManaged("failure")
  }

  private def checkManaged(operation: String): IO[Unit] =
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val error = new IllegalStateException("handler")
      for {
        calls <- Ref.of[IO, Int](0)
        commits <- Ref.of[IO, Vector[Long]](Vector.empty)
        committer = KafkaCommitter[IO](
          offsets => commits.update(_ ++ offsets.valuesIterator.map(_.offset()).toVector),
          IO.raiseError(new AssertionError("unexpected committer metadata"))
        )
        records = List(1L, 2L).map { offset =>
          CommittableConsumerRecord(
            ConsumerRecord("orders", 0, offset, "key", "value"),
            CommittableOffset[IO](new TopicPartition("orders", 0), new OffsetAndMetadata(offset + 1L), committer)
          )
        }
        bound = Stream.emit(StubKafkaConsumer.streaming(records)).covary[IO].instrumented(KafkaTelemetry.Config.default)
        result <- operation match {
          case "chunk"   => bound.consumeChunkInstrumented(_ => calls.update(_ + 1).as(CommitNow)).attempt.as(Nil)
          case "record"  => bound.consumeRecordInstrumented(_ => calls.update(_ + 1)).attempt.as(Nil)
          case "failure" =>
            bound
              .consumeRecordInstrumented(_ => calls.update(_ + 1) *> IO.raiseError[Unit](error))
              .attempt
              .flatMap(result => IO(assertEquals(result, Left(error))))
              .as(Nil)
          case _ => bound.recordsInstrumented(record => calls.update(_ + 1).as(record.record.offset)).compile.toList
        }
        handled <- calls.get
        committed <- commits.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        val processCount = if (operation == "chunk" || operation == "failure") 1 else 2
        val shouldCommit = operation == "chunk" || operation == "record"
        assertEquals(handled, processCount)
        assertEquals(committed, if (shouldCommit) Vector(3L) else Vector.empty)
        assertEquals(result, if (operation == "records") List(1L, 2L) else Nil)
        val errors =
          if (operation == "failure") Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
          else Attributes.empty
        val processes = List.fill(processCount)(
          root(
            SpanExpectation
              .consumer("process orders")
              .status(if (operation == "failure") StatusExpectation.error else StatusExpectation.unset)
              .attributesSubset(errors)
          )
        )
        val commit = if (shouldCommit) List(root(SpanExpectation.client("commit orders"))) else Nil
        assertSpans(
          spans,
          TraceForestExpectation.unordered(
            root(SpanExpectation.client("poll orders")),
            (processes ++ commit): _*
          )
        )
        val expected = List(
          MetricExpectation
            .sum[Long]("messaging.client.consumed.messages")
            .exactlyPoints(
              PointExpectation.numeric(2L).attributesExact(attributes("poll"))
            ),
          MetricExpectation
            .histogram("messaging.process.duration")
            .exactlyPoints(
              PointExpectation.histogram.count(processCount.toLong).attributesExact(attributes("process") ++ errors)
            )
        ) ++ (if (shouldCommit)
                List(
                  MetricExpectation
                    .histogram("messaging.client.operation.duration")
                    .exactlyPoints(
                      PointExpectation.histogram
                        .count(1)
                        .attributesExact(attributes("commit") + Attribute("messaging.operation.type", "settle"))
                    )
                )
              else Nil)
        assertMetrics(data, expected: _*)
      }
    }

  test("batched commits preserve each committer and highest offsets without counting delivery") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        seen <- Ref.of[IO, Vector[(String, Long)]](Vector.empty)
        first = KafkaCommitter[IO](
          offsets => seen.update(_ :+ ("first" -> offsets.valuesIterator.next().offset())),
          IO.raiseError(new AssertionError("committer metadata"))
        )
        second = KafkaCommitter[IO](
          offsets => seen.update(_ :+ ("second" -> offsets.valuesIterator.next().offset())),
          IO.raiseError(new AssertionError("committer metadata"))
        )
        telemetry <- KafkaTelemetry.create[IO](KafkaTelemetry.Config.default)
        consumer = telemetry.consumerTelemetry(
          ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("consumer-group")))
        )
        offset = (value: Long, committer: KafkaCommitter[IO]) =>
          CommittableOffset[IO](new TopicPartition("orders", 0), new OffsetAndMetadata(value), committer)
        _ <- Stream
          .emits(List(offset(1, first), offset(3, first), offset(2, second), offset(7, second)))
          .covary[IO]
          .through(consumer.commitBatchWithin(4, 1.second))
          .compile
          .drain
        committed <- seen.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(committed.sorted, Vector("first" -> 3L, "second" -> 7L))
        val commit = root(SpanExpectation.client("commit orders"))
        assertSpans(spans, TraceForestExpectation.unordered(commit, commit))
        assertMetrics(
          data,
          MetricExpectation
            .histogram("messaging.client.operation.duration")
            .exactlyPoints(
              PointExpectation.histogram
                .count(2)
                .attributesExact(attributes("commit") + Attribute("messaging.operation.type", "settle"))
            )
        )
      }
    }
  }

  private def attributes(operation: String): Attributes = Attributes(
    Attribute("messaging.system.name", "kafka"),
    Attribute("messaging.operation.name", operation),
    Attribute("messaging.consumer.group.name", "consumer-group")
  )
}
