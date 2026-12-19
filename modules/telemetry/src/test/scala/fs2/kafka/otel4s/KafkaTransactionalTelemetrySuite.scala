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

import cats.effect.{IO, Ref, Resource}
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.internal.StubKafkaProducer
import org.apache.kafka.clients.consumer.{ConsumerGroupMetadata, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation}
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, StatusExpectation, TraceForestExpectation}

final class KafkaTransactionalTelemetrySuite extends KafkaTelemetryTestSupport {
  test("disabled signals delegate nonempty transactions to the raw producer overrides") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
      for {
        calls <- Ref.of[IO, Vector[String]](Vector.empty)
        settings = ProducerSettings[IO, String, String](Serializer.asNull[IO, String], Serializer.asNull[IO, String])
        raw = new StubKafkaProducer[String, String](settings) {
          override def produceTransactionally(
              batch: ProducerRecords[String, String]
          ): IO[ProducerResult[String, String]] =
            IO(assertEquals(batch, records)) *> calls.update(_ :+ "transaction").as(Chunk.empty)
          override def produceAndCommitTransactionally(
              batch: TransactionalProducerRecords[IO, String, String]
          ): IO[ProducerResult[String, String]] =
            IO(assertEquals(batch.flatMap(_.records), records)) *> calls.update(_ :+ "commit").as(Chunk.empty)
        }
        telemetry <- KafkaTelemetry.create[IO](KafkaTelemetry.Config.default.withoutTracing.withoutMetrics)
        producer = telemetry.producer(raw)
        offset = CommittableOffset[IO](
          new TopicPartition("input", 0),
          new OffsetAndMetadata(42L),
          KafkaCommitter[IO](
            _ => IO.raiseError(new AssertionError("unexpected commit")),
            IO.raiseError(new AssertionError("unexpected metadata"))
          )
        )
        _ <- producer.produceTransactionally(records)
        _ <- producer.produceAndCommitTransactionally(
          Chunk.singleton(CommittableProducerRecords.one(ProducerRecord("orders", "key", "value"), offset))
        )
        recorded <- calls.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(recorded, Vector("transaction", "commit"))
        assertSpans(spans, TraceForestExpectation.empty)
        assertMetrics(data)
      }
    }
  }

  test("transaction offset failure preserves an already successful send in both signals") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val error = new IllegalStateException("offsets")
      for {
        events <- Ref.of[IO, Vector[String]](Vector.empty)
        exits <- Ref.of[IO, List[Resource.ExitCase]](Nil)
        settings = ProducerSettings[IO, String, String](Serializer.asNull[IO, String], Serializer.asNull[IO, String])
        raw = new StubKafkaProducer[String, String](settings) {
          override def produce(records: ProducerRecords[String, String]): IO[IO[ProducerResult[String, String]]] =
            events.update(_ :+ "submit").as(events.update(_ :+ "await").as(Chunk.empty))
          override def transaction: Resource[IO, Unit] =
            Resource.makeCase(events.update(_ :+ "begin")) { (_, exit) =>
              exits.update(exit :: _) *> events.update(_ :+ "release")
            }
          override def sendOffsetsToTransaction(
              offsets: Map[TopicPartition, OffsetAndMetadata],
              group: ConsumerGroupMetadata
          ): IO[Unit] =
            events.update(_ :+ "offsets") *> IO.raiseError(error)
        }
        telemetry <- KafkaTelemetry.create[IO](KafkaTelemetry.Config.default)
        offset = CommittableOffset[IO](
          new TopicPartition("input", 0),
          new OffsetAndMetadata(42L),
          KafkaCommitter[IO](_ => IO.unit, IO.pure(groupMetadata))
        )
        records = Chunk.singleton(CommittableProducerRecords.one(ProducerRecord("orders", "key", "value"), offset))
        result <- telemetry.producer(raw).produceAndCommitTransactionally(records).attempt
        recorded <- events.get
        released <- exits.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(result, Left(error))
        assertEquals(recorded, Vector("begin", "submit", "await", "offsets", "release"))
        assertEquals(released, List(Resource.ExitCase.Errored(error)))
        assertSpans(
          spans,
          TraceForestExpectation
            .unordered(root(SpanExpectation.producer("send orders").status(StatusExpectation.unset)))
        )
        assertMetrics(
          data,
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
                  )
                )
            ),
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
        )
      }
    }
  }

  @annotation.nowarn("msg=deprecated")
  private def groupMetadata: ConsumerGroupMetadata = new ConsumerGroupMetadata("workers")
}
