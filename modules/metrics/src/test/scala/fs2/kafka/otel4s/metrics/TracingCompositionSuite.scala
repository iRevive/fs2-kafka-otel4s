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

import scala.jdk.CollectionConverters._

import cats.effect.IO
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.trace.{KafkaTracer, StubKafkaConsumer, StubKafkaProducer}

final class TracingCompositionSuite extends KafkaMetricsTestSupport {

  test("a traced metered producer emits both spans and metrics") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      implicit val tp = kit.tracerProvider
      implicit val cm = kit.contextManager
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        producer = tracer.producer(metrics.producer(StubKafkaProducer.metadataOnly[String, String]()))
        _ <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).flatten
        spans <- kit.finishedSpans
        collected <- collect(kit)
      } yield {
        assertEquals(spans.map(_.getName), List("send orders"))
        assertEquals(collected("messaging.client.sent.messages").points.map(_.value), List(1.0))
        assertEquals(collected("messaging.client.operation.duration").points.map(_.value), List(1.0))
      }
    }
  }

  test("a traced metered consumer emits both spans and metrics") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      implicit val tp = kit.tracerProvider
      implicit val cm = kit.contextManager
      val records = List(ConsumerRecord("orders", 0, 1L, "k1", "v1"), ConsumerRecord("orders", 0, 2L, "k2", "v2"))
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        metered = metrics.consumer(StubKafkaConsumer.streaming(records.map(StubKafkaConsumer.committableRecord)))
        traced = tracer.consumer(metered)
        _ <- traced.consumeChunkTraced(chunk => metered.processBatch(chunk)(IO.pure(CommitNow))).attempt
        spans <- kit.finishedSpans
        collected <- collect(kit)
      } yield {
        assertEquals(spans.map(_.getName).toSet, Set("poll orders", "process orders", "commit orders"))
        assertEquals(collected("messaging.client.consumed.messages").points.map(_.value), List(2.0))
        assertEquals(collected("messaging.process.duration").points.map(_.value), List(1.0))
        assertEquals(
          collected("messaging.client.operation.duration").points.map(_.attributes.get("messaging.operation.type")),
          List(Some("settle"))
        )
        assert(spans.forall(_.getAttributes.asMap().asScala.nonEmpty))
      }
    }
  }

}
