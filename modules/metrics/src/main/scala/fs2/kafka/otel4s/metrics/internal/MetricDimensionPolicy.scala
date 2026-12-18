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

package fs2.kafka.otel4s.metrics.internal

import fs2.kafka.otel4s.internal.KafkaOperationMetadata
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.metrics.KafkaMetrics.Destination

/** Only approved, bounded dimensions enter metrics. Callers must establish low cardinality for concrete destinations.
  * Templates take precedence over concrete names. Partition IDs are meaningful only with a concrete destination. No
  * message keys, offsets, client IDs, batch sizes or arbitrary trace attributes are copied into metric labels.
  */
private[otel4s] final case class MetricDimensions(
    destination: Option[String] = None,
    destinationTemplate: Option[String] = None,
    partition: Option[String] = None,
    consumerGroup: Option[String] = None,
    serverAddress: Option[String] = None,
    serverPort: Option[Int] = None
)

/** Projects operation metadata according to the configured destination, partition, and endpoint policies. Projection is
  * evaluated by the metric recorder inside its error boundary, so user mapping failures are contained there.
  */
private[otel4s] final class MetricDimensionPolicy[F[_]](config: KafkaMetrics.Config[F]) {
  def project(metadata: KafkaOperationMetadata): MetricDimensions = {
    val topics = metadata.destinations.map(_.topic)
    val projected = topics.toList.map(config.destination)
    val destination =
      if (topics.size == 1) projected.head
      else
        projected.headOption.flatten.collect {
          case template: Destination.Template if projected.forall(_.contains(template)) => template
        }
    val partitions = metadata.destinations.flatMap(_.partition)
    MetricDimensions(
      destination = destination.collect { case Destination.Name(value) => value },
      destinationTemplate = destination.collect { case Destination.Template(value) => value },
      partition = Option.when(
        config.partitionIdsEnabled && topics.size == 1 && partitions.size == 1 &&
          metadata.destinations.forall(_.partition.nonEmpty)
      )(partitions.head),
      consumerGroup = metadata.group,
      serverAddress = config.serverAddress,
      serverPort = config.serverPort
    )
  }
}
