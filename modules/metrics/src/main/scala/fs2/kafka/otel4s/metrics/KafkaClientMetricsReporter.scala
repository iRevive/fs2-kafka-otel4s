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

import java.util.{List => JList, Map => JMap}
import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._

import fs2.kafka.otel4s.metrics.internal.ClientMetricsBridge
import org.apache.kafka.common.{ClusterResource, ClusterResourceListener}
import org.apache.kafka.common.metrics.{KafkaMetric, MetricsReporter}

/** A Kafka [[org.apache.kafka.common.metrics.MetricsReporter]] that forwards Kafka client metrics to otel4s.
  *
  * Kafka instantiates this class from the `metric.reporters` client property. Do not configure it by hand: use
  * [[KafkaClientMetrics.consumerSettings]] or [[KafkaClientMetrics.producerSettings]], which also set the property that
  * binds the reporter to its [[KafkaClientMetrics]]. A reporter without a live binding records nothing.
  */
final class KafkaClientMetricsReporter extends MetricsReporter with ClusterResourceListener {

  @volatile private var bridge: Option[ClientMetricsBridge.Sink] = None
  @volatile private var clusterId: Option[String] = None

  private val currentClusterId: () => Option[String] = () => clusterId

  override def configure(configs: JMap[String, ?]): Unit =
    bridge = Option(configs.get(KafkaClientMetricsReporter.IdProperty))
      .map(_.toString)
      .flatMap(KafkaClientMetricsReporter.lookup)

  override def init(metrics: JList[KafkaMetric]): Unit =
    metrics.asScala.foreach(metricChange)

  override def metricChange(metric: KafkaMetric): Unit =
    bridge.foreach(_.metricChange(this, metric, currentClusterId))

  override def metricRemoval(metric: KafkaMetric): Unit =
    bridge.foreach(_.metricRemoval(this, metric.metricName()))

  override def close(): Unit =
    bridge.foreach(_.removeAll(this))

  override def onUpdate(clusterResource: ClusterResource): Unit =
    Option(clusterResource).flatMap(r => Option(r.clusterId())).filter(_.nonEmpty).foreach { id =>
      clusterId = Some(id)
    }

}

object KafkaClientMetricsReporter {

  /** Client property that binds a reporter instance to its [[KafkaClientMetrics]]. */
  private[otel4s] val IdProperty: String = "fs2.kafka.otel4s.metrics.reporter.id"

  private val bridges = new ConcurrentHashMap[String, ClientMetricsBridge.Sink]()

  private[otel4s] def register(id: String, bridge: ClientMetricsBridge.Sink): Unit = {
    bridges.put(id, bridge)
    ()
  }

  private[otel4s] def unregister(id: String): Unit = {
    bridges.remove(id)
    ()
  }

  private def lookup(id: String): Option[ClientMetricsBridge.Sink] =
    Option(bridges.get(id))

}
