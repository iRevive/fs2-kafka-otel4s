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

import cats.effect.IO
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.trace.StubKafkaProducer
import io.opentelemetry.sdk.metrics.data.MetricDataType
import org.typelevel.otel4s.Attribute

final class KafkaProducerMetricsSuite extends KafkaMetricsTestSupport {

  private val Base = Map("messaging.system.name" -> "kafka", "messaging.operation.name" -> "send")
  private val Send = Base + ("messaging.operation.type" -> "send")

  test("a single record records the send duration and one sent message") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        producer = metrics.producer(StubKafkaProducer.metadataOnly[String, String]())
        _ <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).flatten
        collected <- collect(kit)
      } yield {
        val duration = collected("messaging.client.operation.duration")
        assertEquals(duration.tpe, MetricDataType.HISTOGRAM)
        assertEquals(duration.unit, "s")
        assertEquals(duration.boundaries, SemconvBoundaries)
        assertEquals(
          duration.points.map(_.attributes),
          List(
            Send ++ Map("messaging.destination.name" -> "orders", "messaging.destination.partition.id" -> "0")
          )
        )

        val sent = collected("messaging.client.sent.messages")
        assertEquals(sent.tpe, MetricDataType.LONG_SUM)
        assertEquals(sent.unit, "{message}")
        assertEquals(
          sent.points,
          List(
            Point(
              Base ++ Map("messaging.destination.name" -> "orders", "messaging.destination.partition.id" -> "0"),
              1.0
            )
          )
        )
        assert(!collected.contains("messaging.client.consumed.messages"))
      }
    }
  }

  test("a batch counts sent messages per destination and omits ambiguous destinations from the duration") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      val records = Chunk(
        ProducerRecord("orders", "a", "1").withPartition(1),
        ProducerRecord("orders", "b", "2").withPartition(1),
        ProducerRecord("payments", "c", "3").withPartition(1)
      )
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        producer = metrics.producer(StubKafkaProducer.metadataOnly[String, String]())
        _ <- producer.produce(records).flatten
        collected <- collect(kit)
      } yield {
        assertEquals(collected("messaging.client.operation.duration").points, List(Point(Send, 1.0)))
        assertEquals(
          collected("messaging.client.sent.messages").points.toSet,
          Set(
            Point(
              Base ++ Map("messaging.destination.name" -> "orders", "messaging.destination.partition.id" -> "1"),
              2.0
            ),
            Point(
              Base ++ Map("messaging.destination.name" -> "payments", "messaging.destination.partition.id" -> "1"),
              1.0
            )
          )
        )
      }
    }
  }

  test("a failed acknowledgement records error.type") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        producer = metrics.producer(StubKafkaProducer.failingAwait[String, String](new IllegalStateException("boom")))
        result <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).flatten.attempt
        collected <- collect(kit)
      } yield {
        assert(result.isLeft)
        val error = Map("error.type" -> "java.lang.IllegalStateException", "messaging.destination.name" -> "orders")
        assertEquals(collected("messaging.client.operation.duration").points.map(_.attributes), List(Send ++ error))
        assertEquals(collected("messaging.client.sent.messages").points, List(Point(Base ++ error, 1.0)))
      }
    }
  }

  test("a failed submission records error.type") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        producer = metrics.producer(StubKafkaProducer.failingOuter[String, String](new IllegalStateException("boom")))
        result <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).attempt
        collected <- collect(kit)
      } yield {
        assert(result.isLeft)
        assertEquals(
          collected("messaging.client.sent.messages").points,
          List(
            Point(
              Base ++ Map("error.type" -> "java.lang.IllegalStateException", "messaging.destination.name" -> "orders"),
              1.0
            )
          )
        )
      }
    }
  }

  test("transactional produce goes through the metered send") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        recorder <- StubKafkaProducer.recorder[String, String]()
        producer = metrics.producer(recorder)
        _ <- producer.produceTransactionally(
          Chunk(ProducerRecord("orders", "a", "1"), ProducerRecord("orders", "b", "2"))
        )
        uses <- recorder.getTransactionUses
        collected <- collect(kit)
      } yield {
        assertEquals(uses, 1)
        assertEquals(collected("messaging.client.sent.messages").points.map(_.value).sum, 2.0)
        assertEquals(collected("messaging.client.operation.duration").points.map(_.value).sum, 1.0)
      }
    }
  }

  test("configured constant and server attributes are attached") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      val config = KafkaMetrics.Config.default
        .withBootstrapServers("kafka-1:9092,kafka-2:9093")
        .addConstAttributes(Attribute("deployment.environment.name", "test"))
      for {
        metrics <- KafkaMetrics.create[IO](config)
        producer = metrics.producer(StubKafkaProducer.metadataOnly[String, String]())
        _ <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).flatten
        collected <- collect(kit)
      } yield {
        val attributes = collected("messaging.client.sent.messages").points.map(_.attributes).head
        assertEquals(attributes.get("server.address"), Some("kafka-1"))
        assertEquals(attributes.get("server.port"), Some("9092"))
        assertEquals(attributes.get("deployment.environment.name"), Some("test"))
      }
    }
  }

  test("empty input records nothing and serializer changes keep metering") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        recorder <- StubKafkaProducer.recorder[String, String]()
        producer = metrics.producer(recorder)
        _ <- producer.produce(Chunk.empty[ProducerRecord[String, String]]).flatten
        empty <- collect(kit)
        switched = producer.withSerializers(Serializer.asNull[IO, Int], Serializer.asNull[IO, Int])
        _ <- switched.produce(ProducerRecords.one(ProducerRecord("orders", 1, 2))).flatten
        collected <- collect(kit)
      } yield {
        assertEquals(empty, Map.empty[String, Metric])
        assertEquals(collected("messaging.client.sent.messages").points.map(_.value).sum, 1.0)
      }
    }
  }

  test("noop metrics record nothing") {
    testkit.use { kit =>
      val metrics = KafkaMetrics.noop[IO]
      val producer = metrics.producer(StubKafkaProducer.metadataOnly[String, String]())
      for {
        result <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).flatten
        collected <- collect(kit)
      } yield {
        assertEquals(result.size, 1)
        assertEquals(collected, Map.empty[String, Metric])
      }
    }
  }

  test("parseBootstrapServers selects the first server") {
    assertEquals(KafkaMetrics.Config.parseBootstrapServers("a:1,b:2"), Some(("a", Some(1))))
    assertEquals(KafkaMetrics.Config.parseBootstrapServers("a"), Some(("a", None)))
    assertEquals(KafkaMetrics.Config.parseBootstrapServers(" "), None)
  }

}
