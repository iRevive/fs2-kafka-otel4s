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
import cats.syntax.all._
import fs2.{Chunk, Stream}
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.metrics.syntax._
import fs2.kafka.otel4s.syntax._
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.trace.syntax._
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, TraceForestExpectation}

final class KafkaInstrumentationSyntaxSuite extends KafkaTracingTestSupport {
  for (metricsOnly <- List(true, false); configured <- List(true, false); streamed <- List(true, false)) {
    test(
      s"producer syntax preserves signals and awaits: metricsOnly=$metricsOnly configured=$configured streamed=$streamed"
    ) {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        for {
          raw <- StubKafkaProducer.recorder[String, String]()
          metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          telemetry <- KafkaTelemetry.create[IO](
            KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          )
          producers = Stream.emits(List(raw, raw)).covary[IO]
          bound <-
            if (streamed) {
              val stream =
                if (metricsOnly && configured)
                  producers.withMetrics(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
                else if (metricsOnly) producers.withMetrics(metrics)
                else if (configured)
                  producers.instrumented(
                    KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
                  )
                else producers.instrumented(telemetry)
              stream.compile.toList
            } else {
              val producer =
                if (metricsOnly && configured) raw.withMetrics(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
                else if (metricsOnly) IO.pure(raw.withMetrics(metrics))
                else if (configured)
                  raw.instrumented(
                    KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
                  )
                else IO.pure(raw.instrumented(telemetry))
              producer.map(List(_))
            }
          awaits <- bound.traverse(_.produce(ProducerRecords.one(ProducerRecord("orders", "key", "value"))))
          before <- raw.getCompletions
          _ <- awaits.traverse_(_.replicateA_(2))
          completed <- raw.getCompletions
          sent <- raw.getCaptured
          spans <- kit.finishedSpans
          measurements <- kit.collectMetrics
        } yield {
          val count = if (streamed) 2 else 1
          assertEquals(before, 0)
          assertEquals(completed, count * 2)
          assertEquals(sent.size, 1)
          assertExpected(
            spans,
            if (metricsOnly) TraceForestExpectation.empty
            else
              TraceForestExpectation.unordered(
                root(SpanExpectation.producer("send orders")),
                List.fill(count - 1)(root(SpanExpectation.producer("send orders"))): _*
              )
          )
          assertEquals(
            MetricExpectations.checkAll(
              measurements,
              List(
                MetricExpectation
                  .histogram("messaging.client.operation.duration")
                  .exactlyPoints(PointExpectation.histogram.count(count.toLong)),
                MetricExpectation
                  .sum[Long]("messaging.client.sent.messages")
                  .exactlyPoints(PointExpectation.numeric(count.toLong))
              )
            ),
            Right(())
          )
        }
      }
    }
  }

  for (
    metricsOnly <- List(true, false); configured <- List(true, false); operation <- List("chunk", "record", "records")
  ) {
    test(
      s"consumer syntax preserves processing and commits: metricsOnly=$metricsOnly configured=$configured operation=$operation"
    ) {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        for {
          calls <- Ref.of[IO, Int](0)
          commits <- Ref.of[IO, Vector[Long]](Vector.empty)
          committer = KafkaCommitter[IO](
            offsets => commits.update(_ ++ offsets.valuesIterator.map(_.offset()).toVector),
            IO.raiseError(new AssertionError("unexpected committer metadata lookup"))
          )
          records = List(1L, 2L).map { value =>
            CommittableConsumerRecord(
              ConsumerRecord("orders", 0, value, "key", "value"),
              CommittableOffset[IO](new TopicPartition("orders", 0), new OffsetAndMetadata(value + 1L), committer)
            )
          }
          raw = StubKafkaConsumer.streaming(records)
          metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          telemetry <- KafkaTelemetry.create[IO](
            KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          )
          consumers = Stream.emit(raw).covary[IO]
          bound =
            if (metricsOnly && configured)
              consumers.withMetrics(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
            else if (metricsOnly) consumers.withMetrics(metrics)
            else if (configured)
              consumers.instrumented(
                KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
              )
            else consumers.instrumented(telemetry)
          result <- operation match {
            case "chunk" =>
              val handler: Chunk[ConsumerRecord[String, String]] => IO[CommitNow] =
                _ => calls.update(_ + 1).as(CommitNow)
              (if (metricsOnly) bound.consumeChunkMetered(handler) else bound.consumeChunkInstrumented(handler)).attempt
                .as(List.empty[Long])
            case "record" =>
              val handler: ConsumerRecord[String, String] => IO[Unit] = _ => calls.update(_ + 1)
              (if (metricsOnly) bound.consumeRecordMetered(handler)
               else bound.consumeRecordInstrumented(handler)).attempt.as(List.empty[Long])
            case _ =>
              val handler: CommittableConsumerRecord[IO, String, String] => IO[Long] =
                record => calls.update(_ + 1).as(record.record.offset)
              (if (metricsOnly) bound.recordsMetered(handler) else bound.recordsInstrumented(handler)).compile.toList
          }
          handled <- calls.get
          committed <- commits.get
          spans <- kit.finishedSpans
          measurements <- kit.collectMetrics
        } yield {
          val processCount = if (operation == "chunk") 1 else 2
          assertEquals(handled, processCount)
          assertEquals(committed, if (operation == "records") Vector.empty else Vector(3L))
          assertEquals(result, if (operation == "records") List(1L, 2L) else Nil)
          val processes = List.fill(processCount)(root(SpanExpectation.consumer("process orders")))
          val commit = if (operation == "records") Nil else List(root(SpanExpectation.client("commit orders")))
          assertExpected(
            spans,
            if (metricsOnly) TraceForestExpectation.empty
            else
              TraceForestExpectation
                .unordered(root(SpanExpectation.client("poll orders")), (processes ::: commit): _*)
          )
          assertEquals(
            MetricExpectations.checkAll(
              measurements,
              List(
                MetricExpectation
                  .sum[Long]("messaging.client.consumed.messages")
                  .exactlyPoints(PointExpectation.numeric(2L)),
                MetricExpectation
                  .histogram("messaging.process.duration")
                  .exactlyPoints(PointExpectation.histogram.count(processCount.toLong))
              ) ++ (if (operation == "records") Nil
                    else
                      List(
                        MetricExpectation
                          .histogram("messaging.client.operation.duration")
                          .exactlyPoints(PointExpectation.histogram.count(1))
                      ))
            ),
            Right(())
          )
        }
      }
    }
  }

  test("metrics binding syntax needs no tracing capabilities or key renderer") {
    final class OpaqueKey
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        direct = raw.withMetrics(metrics)
        configured <- raw.withMetrics(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        streamed <- Stream.emit(raw).covary[IO].withMetrics(metrics).compile.onlyOrError
        configuredStream <- Stream
          .emit(raw)
          .covary[IO]
          .withMetrics(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          .compile
          .onlyOrError
        _ <- List(direct, configured, streamed, configuredStream).traverse_(
          _.produce(ProducerRecords.one(ProducerRecord("orders", new OpaqueKey, "value"))).flatten
        )
        consumer = StubKafkaConsumer.streaming(
          List(
            StubKafkaConsumer.committableRecord(
              ConsumerRecord("orders", 0, 1L, new OpaqueKey, "value")
            )
          )
        )
        values <- Stream
          .emit(consumer)
          .covary[IO]
          .withMetrics(metrics)
          .recordsMetered(record => IO.pure(record.record.value))
          .compile
          .toList
        configuredValues <- Stream
          .emit(consumer)
          .covary[IO]
          .withMetrics(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          .recordsMetered(record => IO.pure(record.record.value))
          .compile
          .toList
        spans <- kit.finishedSpans
      } yield {
        assertEquals(values, List("value"))
        assertEquals(configuredValues, List("value"))
        assertExpected(spans, TraceForestExpectation.empty)
      }
    }
  }

  test("tracing, metrics, and combined syntax imports coexist") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        raw <- StubKafkaProducer.recorder[String, String]()
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        traced = raw.traced(tracer)
        _ <- traced.produce(ProducerRecords.one(ProducerRecord("orders", "key", "value"))).flatten
        spans <- kit.finishedSpans
      } yield assertExpected(spans, TraceForestExpectation.unordered(root(SpanExpectation.producer("send orders"))))
    }
  }
}
