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
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.trace.{StubKafkaConsumer, StubKafkaProducer}
import org.typelevel.otel4s.semconv.{MetricSpec, Requirement}
import org.typelevel.otel4s.semconv.experimental.metrics.MessagingExperimentalMetrics

final class SemanticConventionsSuite extends KafkaMetricsTestSupport {

  private val specs: List[MetricSpec] = List(
    MessagingExperimentalMetrics.ClientOperationDuration,
    MessagingExperimentalMetrics.ClientSentMessages,
    MessagingExperimentalMetrics.ClientConsumedMessages,
    MessagingExperimentalMetrics.ProcessDuration
  )

  test("recorded instruments match the messaging semantic conventions") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      val records = List(ConsumerRecord("orders", 0, 1L, "k", "v"))
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default.withServerAddress("kafka", Some(9092)))
        producer = metrics.producer(StubKafkaProducer.failingAwait[String, String](new RuntimeException("boom")))
        _ <- producer.produce(ProducerRecords.one(ProducerRecord("orders", "k", "v"))).flatten.attempt
        consumer = metrics.consumer(StubKafkaConsumer.streaming(records.map(StubKafkaConsumer.committableRecord)))
        _ <- consumer.consumeChunk(chunk => consumer.processBatch(chunk)(IO.pure(CommitNow))).attempt
        collected <- collect(kit)
      } yield specs.foreach { spec =>
        val metric = collected(spec.name)
        assertEquals(metric.unit, spec.unit, spec.name)
        assertEquals(metric.description, spec.description, spec.name)

        val allowed = spec.attributeSpecs.map(_.key.name).toSet
        val required = spec.attributeSpecs.filter(_.requirement.level == Requirement.Level.Required)
        metric.points.foreach { point =>
          assert(point.attributes.keySet.subsetOf(allowed), s"${spec.name}: ${point.attributes.keySet -- allowed}")
          required.foreach(r => assert(point.attributes.contains(r.key.name), s"${spec.name}: ${r.key.name}"))
        }
      }
    }
  }

}
