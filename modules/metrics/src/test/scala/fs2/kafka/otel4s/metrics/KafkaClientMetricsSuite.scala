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

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import cats.effect.IO
import fs2.kafka._
import io.opentelemetry.sdk.metrics.data.MetricDataType
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.common.metrics.{MetricConfig, Metrics, MetricsReporter}
import org.apache.kafka.common.metrics.stats.{CumulativeCount, CumulativeSum, Value}
import org.apache.kafka.common.utils.Time

final class KafkaClientMetricsSuite extends KafkaMetricsTestSupport {

  private val bootstrap = "127.0.0.1:1"

  test("a real consumer reports kafka.consumer.* instruments until it is closed") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      val settings =
        ConsumerSettings[IO, String, String]
          .withBootstrapServers(bootstrap)
          .withGroupId("group")
          .withClientId("metered-consumer")
      KafkaMetrics.create[IO](KafkaMetrics.Config.default).flatMap { metrics =>
        metrics.clientMetrics.use { clientMetrics =>
          for {
            open <- KafkaConsumer.resource(clientMetrics.consumerSettings(settings)).use(_ => collect(kit))
            closed <- collect(kit)
          } yield {
            val consumerMetrics = open.filter(_._1.startsWith("kafka.consumer."))
            assert(consumerMetrics.nonEmpty, open.keys.toList.sorted)

            val connectionCloses = open("kafka.consumer.connection_close_total")
            assertEquals(connectionCloses.tpe, MetricDataType.DOUBLE_SUM)
            assert(connectionCloses.points.forall(_.attributes.get("client-id").contains("metered-consumer")))

            assertEquals(open("kafka.consumer.io_ratio").tpe, MetricDataType.DOUBLE_GAUGE)
            assert(open.keys.forall(!_.startsWith("kafka.producer.")))

            assertEquals(closed.keys.filter(_.startsWith("kafka.")).toList, Nil)
          }
        }
      }
    }
  }

  test("a real producer reports kafka.producer.* instruments until it is closed") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      val settings =
        ProducerSettings[IO, String, String]
          .withBootstrapServers(bootstrap)
          .withClientId("metered-producer")
          .withCloseTimeout(1.second)
      KafkaMetrics.create[IO](KafkaMetrics.Config.default).flatMap { metrics =>
        metrics.clientMetrics.use { clientMetrics =>
          for {
            open <- KafkaProducer.resource(clientMetrics.producerSettings(settings)).use(_ => collect(kit))
            closed <- collect(kit)
          } yield {
            val sends = open("kafka.producer.record_send_total")
            assertEquals(sends.tpe, MetricDataType.DOUBLE_SUM)
            assert(sends.points.exists(_.attributes.get("client-id").contains("metered-producer")))
            assertEquals(open("kafka.producer.buffer_available_bytes").tpe, MetricDataType.DOUBLE_GAUGE)
            assert(open.keys.forall(!_.startsWith("kafka.consumer.")))

            assertEquals(closed.keys.filter(_.startsWith("kafka.")).toList, Nil)
          }
        }
      }
    }
  }

  test("settings helpers append the reporter to configured metric reporters") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      KafkaMetrics
        .create[IO](KafkaMetrics.Config.default)
        .flatMap(_.clientMetrics.use { clientMetrics =>
          IO {
            val settings = clientMetrics.producerSettings(
              ProducerSettings[IO, String, String]
                .withProperty(CommonClientConfigs.METRIC_REPORTER_CLASSES_CONFIG, "com.example.Reporter")
            )
            val twice = clientMetrics.producerSettings(settings)
            assertEquals(
              twice.properties.get(CommonClientConfigs.METRIC_REPORTER_CLASSES_CONFIG),
              Some(s"com.example.Reporter,${classOf[KafkaClientMetricsReporter].getName}")
            )
            assert(twice.properties.contains(KafkaClientMetricsReporter.IdProperty))
          }
        })
    }
  }

  test("metrics map like the Java instrumentation and higher-dimension metrics replace lower ones") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      KafkaMetrics
        .create[IO](KafkaMetrics.Config.default)
        .flatMap(_.clientMetrics.use { clientMetrics =>
          val properties = clientMetrics.consumerSettings(ConsumerSettings[IO, String, String]).properties
          val reporter = new KafkaClientMetricsReporter
          reporter.configure(properties.asJava)
          val kafkaMetrics = new Metrics(new MetricConfig(), List[MetricsReporter](reporter).asJava, Time.SYSTEM)

          def name(metric: String, group: String, tags: Map[String, String]) =
            kafkaMetrics.metricName(metric, group, s"$metric description", tags.asJava)

          val clientTags = Map("client-id" -> "c1")
          val topicTags = clientTags + ("topic" -> "orders")

          for {
            _ <- IO {
              kafkaMetrics.addMetric(
                name("bytes-consumed-total", "consumer-fetch-manager-metrics", clientTags),
                new CumulativeSum()
              )
              kafkaMetrics.addMetric(
                name("records-consumed-total", "consumer-fetch-manager-metrics", clientTags),
                new CumulativeCount()
              )
              kafkaMetrics
                .addMetric(name("fetch-latency-avg", "consumer-fetch-manager-metrics", clientTags), new Value())
              kafkaMetrics.addMetric(name("ignored-total", "app-info", clientTags), new CumulativeSum())
            }
            before <- collect(kit)
            _ <- IO {
              kafkaMetrics.addMetric(
                name("bytes-consumed-total", "consumer-fetch-manager-metrics", topicTags),
                new CumulativeSum()
              )
              reporter.onUpdate(new org.apache.kafka.common.ClusterResource("cluster-1"))
            }
            after <- collect(kit)
            _ <- IO(kafkaMetrics.removeMetric(name("fetch-latency-avg", "consumer-fetch-manager-metrics", clientTags)))
            removed <- collect(kit)
            _ <- IO(kafkaMetrics.close())
            closed <- collect(kit)
          } yield {
            assertEquals(
              before.keySet,
              Set(
                "kafka.consumer.bytes_consumed_total",
                "kafka.consumer.records_consumed_total",
                "kafka.consumer.fetch_latency_avg"
              )
            )
            val bytes = before("kafka.consumer.bytes_consumed_total")
            assertEquals(bytes.tpe, MetricDataType.DOUBLE_SUM)
            assertEquals(bytes.description, "bytes-consumed-total description")
            assertEquals(bytes.unit, "")
            assertEquals(bytes.points.map(_.attributes), List(clientTags))
            assertEquals(before("kafka.consumer.records_consumed_total").tpe, MetricDataType.DOUBLE_SUM)
            assertEquals(before("kafka.consumer.fetch_latency_avg").tpe, MetricDataType.DOUBLE_GAUGE)

            assertEquals(
              after("kafka.consumer.bytes_consumed_total").points.map(_.attributes),
              List(topicTags + ("messaging.kafka.cluster.id" -> "cluster-1"))
            )

            assert(!removed.contains("kafka.consumer.fetch_latency_avg"))
            assert(removed.contains("kafka.consumer.records_consumed_total"))
            assertEquals(closed, Map.empty[String, Metric])
          }
        })
    }
  }

  test("a reporter records nothing once its client metrics are released") {
    testkit.use { kit =>
      implicit val mp = kit.meterProvider
      for {
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default)
        properties <- metrics.clientMetrics.use(cm =>
          IO(cm.consumerSettings(ConsumerSettings[IO, String, String]).properties)
        )
        _ <- IO {
          val reporter = new KafkaClientMetricsReporter
          reporter.configure(properties.asJava)
          val kafkaMetrics = new Metrics(new MetricConfig(), List[MetricsReporter](reporter).asJava, Time.SYSTEM)
          kafkaMetrics.addMetric(
            kafkaMetrics.metricName(
              "records-consumed-total",
              "consumer-fetch-manager-metrics",
              "",
              Map.empty[String, String].asJava
            ),
            new CumulativeCount()
          )
          kafkaMetrics.close()
        }
        collected <- collect(kit)
      } yield assertEquals(collected, Map.empty[String, Metric])
    }
  }

  test("noop client metrics leave settings unchanged") {
    KafkaMetrics.noop[IO].clientMetrics.use { clientMetrics =>
      IO {
        val settings = ConsumerSettings[IO, String, String].withBootstrapServers(bootstrap)
        assertEquals(clientMetrics.consumerSettings(settings).properties, settings.properties)
      }
    }
  }

}
