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
import cats.effect.{Deferred, IO, Outcome, Ref, Resource}
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.metrics.KafkaMetrics
import org.apache.kafka.clients.consumer.{ConsumerGroupMetadata, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}

final class KafkaTransactionalTelemetrySuite extends KafkaTracingTestSupport {
  for {
    commitOffsets <- List(false, true)
    failureAt <- List("await", "cancel", "offsets", "commit")
    if commitOffsets || failureAt != "offsets"
  } {
    test(s"transaction failure at $failureAt with offsets=$commitOffsets preserves send outcome and resource exit") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val failure = new IllegalStateException(failureAt)
        for {
          events <- Ref.of[IO, Vector[String]](Vector.empty)
          exits <- Ref.of[IO, List[Resource.ExitCase]](Nil)
          awaiting <- Deferred[IO, Unit]
          settings = ProducerSettings[IO, String, String](Serializer.asNull[IO, String], Serializer.asNull[IO, String])
          raw = new StubKafkaProducer[String, String](settings) {
            override def produce(records: ProducerRecords[String, String]): IO[IO[ProducerResult[String, String]]] =
              IO.pure(events.update(_ :+ "await") *> (failureAt match {
                case "await"  => IO.raiseError[ProducerResult[String, String]](failure)
                case "cancel" => awaiting.complete(()) *> IO.never[ProducerResult[String, String]]
                case _        => IO.pure(Chunk.empty)
              }))
            override def transaction: Resource[IO, Unit] =
              Resource.makeCase(events.update(_ :+ "begin")) { (_, exit) =>
                exits.update(exit :: _) *> events.update(_ :+ "release") *>
                  (if (failureAt == "commit" && exit == Resource.ExitCase.Succeeded) IO.raiseError[Unit](failure)
                   else IO.unit)
              }
            override def sendOffsetsToTransaction(
                offsets: Map[TopicPartition, OffsetAndMetadata],
                group: ConsumerGroupMetadata
            ): IO[Unit] =
              events.update(_ :+ "offsets") *>
                (if (failureAt == "offsets") IO.raiseError[Unit](failure) else IO.unit)
          }
          telemetry <- KafkaTelemetry.create[IO](
            KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          )
          producer = telemetry.producer(raw)
          record = ProducerRecord("orders", "key", "value")
          offset = CommittableOffset[IO](
            new TopicPartition("input", 0),
            new OffsetAndMetadata(42L),
            KafkaCommitter[IO](
              _ => IO.unit,
              IO.pure(consumerGroupMetadata("group"))
            )
          )
          operation =
            if (commitOffsets)
              producer.produceAndCommitTransactionally(Chunk.singleton(CommittableProducerRecords.one(record, offset)))
            else producer.produceTransactionally(ProducerRecords.one(record))
          fiber <- operation.attempt.start
          _ <- if (failureAt == "cancel") awaiting.get *> fiber.cancel else IO.unit
          outcome <- fiber.join
          transactionResult <- outcome match {
            case Outcome.Succeeded(result) => result.map(Some(_))
            case _                         => IO.pure(None)
          }
          recordedExits <- exits.get
          recordedEvents <- events.get
          spans <- kit.finishedSpans
          metrics <- kit.collectMetrics
        } yield {
          if (failureAt == "cancel") {
            assertEquals(outcome, Outcome.Canceled[IO, Throwable, Either[Throwable, ProducerResult[String, String]]]())
            assertEquals(recordedExits, List(Resource.ExitCase.Canceled))
          } else {
            assertEquals(transactionResult, Some(Left(failure)))
            assertEquals(
              recordedExits,
              List(
                if (failureAt == "commit") Resource.ExitCase.Succeeded else Resource.ExitCase.Errored(failure)
              )
            )
          }
          assertEquals(
            recordedEvents,
            Vector("begin", "await") ++
              (if (commitOffsets && (failureAt == "offsets" || failureAt == "commit")) Vector("offsets")
               else Vector.empty) :+ "release"
          )
          val sendFailed = failureAt == "await" || failureAt == "cancel"
          val errorAttributes =
            if (!sendFailed) Attributes.empty
            else
              Attributes(
                Attribute("error.type", if (failureAt == "cancel") "canceled" else "java.lang.IllegalStateException")
              )
          assertExpected(
            spans,
            TraceForestExpectation.unordered(
              root(
                SpanExpectation
                  .producer("send orders")
                  .status(if (sendFailed) StatusExpectation.error else StatusExpectation.unset)
                  .attributesSubset(errorAttributes)
              )
            )
          )
          MetricExpectations.checkAll(
            metrics,
            List(
              MetricExpectation
                .histogram("messaging.client.operation.duration")
                .exactlyPoints(
                  PointExpectation.histogram
                    .count(1)
                    .attributesExact(
                      Attributes(
                        Attribute("messaging.system.name", "kafka"),
                        Attribute("messaging.operation.name", "send"),
                        Attribute("messaging.operation.type", "send")
                      ) ++ errorAttributes
                    )
                )
            )
          ) match {
            case Right(_)     => ()
            case Left(errors) => fail(MetricExpectations.format(errors))
          }
        }
      }
    }
  }
  test("disabled telemetry delegates transactional operations directly to the raw producer") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val record = ProducerRecord("orders", "key", "value")
      val records = ProducerRecords.one(record)
      val offset = CommittableOffset[IO](
        new TopicPartition("input", 0),
        new OffsetAndMetadata(42L),
        KafkaCommitter[IO](_ => IO.unit, IO.pure(consumerGroupMetadata("group")))
      )
      val transactional = Chunk.singleton(CommittableProducerRecords.one(record, offset))
      for {
        events <- Ref.of[IO, Vector[String]](Vector.empty)
        settings = ProducerSettings[IO, String, String](Serializer.asNull[IO, String], Serializer.asNull[IO, String])
        raw = new StubKafkaProducer[String, String](settings) {
          override def produceTransactionally(
              actual: ProducerRecords[String, String]
          ): IO[ProducerResult[String, String]] =
            IO(assertEquals(actual, records)) *> events.update(_ :+ "produce").as(Chunk.empty)
          override def produceAndCommitTransactionally(
              actual: TransactionalProducerRecords[IO, String, String]
          ): IO[ProducerResult[String, String]] =
            IO(assertEquals(actual, transactional)) *> events.update(_ :+ "produceAndCommit").as(Chunk.empty)
        }
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config
            .default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
            .withoutTracing
            .withoutMetrics
        )
        producer = telemetry.producer(raw)
        result <- producer.produceTransactionally(records)
        committed <- producer.produceAndCommitTransactionally(transactional)
        recorded <- events.get
        spans <- kit.finishedSpans
        metrics <- kit.collectMetrics
      } yield {
        assertEquals(result, Chunk.empty)
        assertEquals(committed, Chunk.empty)
        assertEquals(recorded, Vector("produce", "produceAndCommit"))
        assertExpected(spans, TraceForestExpectation.empty)
        assertEquals(MetricExpectations.checkAll(metrics, Nil), Right(()))
      }
    }
  }

  // The stub has no live Kafka consumer from which to obtain group metadata.
  @annotation.nowarn("msg=deprecated")
  private def consumerGroupMetadata(groupId: String): ConsumerGroupMetadata =
    new ConsumerGroupMetadata(groupId)

}
