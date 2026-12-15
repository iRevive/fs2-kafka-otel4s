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

package fs2.kafka.otel4s.metrics

import cats.effect.{IO, Ref}
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.trace.StubKafkaConsumer
import io.opentelemetry.sdk.metrics.data.MetricDataType
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

final class KafkaConsumerMetricsSuite extends KafkaMetricsTestSupport {

  private val System = Map("messaging.system.name" -> "kafka")
  private val Group = Map("messaging.consumer.group.name" -> "consumer-group")

  private def destination(topic: String, partition: Int): Map[String, String] =
    Map("messaging.destination.name" -> topic, "messaging.destination.partition.id" -> partition.toString)

  private def committable(
      committer: KafkaCommitter[IO],
      records: List[ConsumerRecord[String, String]]
  ): List[CommittableConsumerRecord[IO, String, String]] =
    records.map { record =>
      CommittableConsumerRecord(
        record,
        CommittableOffset(
          new TopicPartition(record.topic, record.partition),
          new OffsetAndMetadata(record.offset + 1L),
          committer
        )
      )
    }

  private def committer(commits: Ref[IO, Int], fail: Boolean = false): KafkaCommitter[IO] =
    KafkaCommitter[IO](
      _ => commits.update(_ + 1) >> IO.raiseWhen(fail)(new IllegalStateException("commit failed")),
      IO.raiseError(new AssertionError("unexpected metadata"))
    )

  private val records = List(
    ConsumerRecord("orders", 0, 1L, "k1", "v1"),
    ConsumerRecord("orders", 0, 2L, "k2", "v2"),
    ConsumerRecord("orders", 1, 7L, "k3", "v3")
  )

  test("consumeChunk records consumed messages per partition, process and settle durations") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        commits <- Ref[IO].of(0)
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        consumer = metrics.consumer(StubKafkaConsumer.streaming(committable(committer(commits), records)))
        _ <- consumer.consumeChunk(chunk => consumer.processBatch(chunk)(IO.pure(CommitNow))).attempt
        commitCount <- commits.get
        collected <- collect(kit)
      } yield {
        assertEquals(commitCount, 1)

        val consumed = collected("messaging.client.consumed.messages")
        assertEquals(consumed.tpe, MetricDataType.LONG_SUM)
        assertEquals(consumed.unit, "{message}")
        val poll = System ++ Group + ("messaging.operation.name" -> "poll")
        assertEquals(
          consumed.points.toSet,
          Set(Point(poll ++ destination("orders", 0), 2.0), Point(poll ++ destination("orders", 1), 1.0))
        )

        val process = collected("messaging.process.duration")
        assertEquals(process.unit, "s")
        assertEquals(process.boundaries, SemconvBoundaries)
        assertEquals(
          process.points,
          List(
            Point(
              System ++ Group ++ Map("messaging.operation.name" -> "process", "messaging.destination.name" -> "orders"),
              1.0
            )
          )
        )

        val settle = collected("messaging.client.operation.duration")
        assertEquals(settle.boundaries, SemconvBoundaries)
        assertEquals(
          settle.points,
          List(
            Point(
              System ++ Group ++ Map(
                "messaging.operation.name" -> "commit",
                "messaging.operation.type" -> "settle",
                "messaging.destination.name" -> "orders"
              ),
              1.0
            )
          )
        )
      }
    }
  }

  test("process records a single record with its partition and error.type on failure") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        consumer = metrics.consumer(StubKafkaConsumer.metadataOnly[String, String]())
        _ <- consumer.process(records.head)(IO.unit)
        failed <- consumer.process(records.head)(IO.raiseError(new IllegalArgumentException("bad"))).attempt
        collected <- collect(kit)
      } yield {
        assert(failed.isLeft)
        val base = System ++ Group ++ destination("orders", 0) + ("messaging.operation.name" -> "process")
        assertEquals(
          collected("messaging.process.duration").points.toSet,
          Set(Point(base, 1.0), Point(base + ("error.type" -> "java.lang.IllegalArgumentException"), 1.0))
        )
      }
    }
  }

  test("failed commits record error.type and offsets keep batching per committer") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        commits <- Ref[IO].of(0)
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        consumer = metrics.consumer(
          StubKafkaConsumer.streaming(committable(committer(commits, fail = true), records))
        )
        emitted <- consumer.stream.compile.toList
        result <- CommittableOffsetBatch.fromFoldable(emitted.map(_.offset)).commit.attempt
        commitCount <- commits.get
        collected <- collect(kit)
      } yield {
        assert(result.isLeft)
        assertEquals(commitCount, 1)
        assertEquals(
          collected("messaging.client.operation.duration").points.map(_.attributes),
          List(
            System ++ Group ++ Map(
              "messaging.operation.name" -> "commit",
              "messaging.operation.type" -> "settle",
              "messaging.destination.name" -> "orders",
              "error.type" -> "java.lang.IllegalStateException"
            )
          )
        )
      }
    }
  }

  test("commitSync records a settle operation with a single partition") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      val underlying = new StubKafkaConsumer[String, String](
        StubKafkaConsumer.metadataOnly[String, String]().settings
      ) {
        override def commitSync(offsets: Map[TopicPartition, OffsetAndMetadata]): IO[Unit] = IO.unit
      }
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        consumer = metrics.consumer(underlying)
        _ <- consumer.commitSync(Map(new TopicPartition("orders", 3) -> new OffsetAndMetadata(10L)))
        collected <- collect(kit)
      } yield assertEquals(
        collected("messaging.client.operation.duration").points.map(_.attributes),
        List(
          System ++ Group ++ destination("orders", 3) ++ Map(
            "messaging.operation.name" -> "commit",
            "messaging.operation.type" -> "settle"
          )
        )
      )
    }
  }

  test("noop metrics record nothing but keep consumption working") {
    testkit.use { kit =>
      val consumer =
        KafkaMetrics.noop[IO].consumer(StubKafkaConsumer.streaming(records.map(StubKafkaConsumer.committableRecord)))
      for {
        processed <- consumer.processBatch(Chunk.from(records))(IO.pure(records.size))
        emitted <- consumer.stream.compile.toList
        collected <- collect(kit)
      } yield {
        assertEquals(processed, 3)
        assertEquals(emitted.map(_.record), records)
        assertEquals(collected, Map.empty[String, Metric])
      }
    }
  }

}
