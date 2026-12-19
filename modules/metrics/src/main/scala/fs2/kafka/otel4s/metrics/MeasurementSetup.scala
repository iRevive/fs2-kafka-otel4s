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

/** Dimension policy for one measurement. The library owns instrument identity, units, timing, and outcome recording.
  * Mapping functions must be deterministic and non-throwing, and their outputs must have bounded cardinality.
  */
sealed trait MeasurementSetup {
  private[metrics] def destination: String => Option[KafkaMetrics.Destination]
  private[metrics] def partitionIdsEnabled: Boolean
  private[metrics] def consumerGroupEnabled: Boolean

  /** Replaces topic-label projection. `None` omits a label, rather than suppressing the measurement. Templates suppress
    * concrete names and partitions; multi-topic operations retain only a template shared by every topic.
    */
  def withDestinationMapping(f: String => Option[KafkaMetrics.Destination]): MeasurementSetup

  /** Includes concrete names only for the supplied bounded set of topics. */
  final def withDestinationNames(topics: Set[String]): MeasurementSetup =
    withDestinationMapping(topic => Option.when(topics(topic))(KafkaMetrics.Destination.Name(topic)))

  /** Includes partitions only alongside a concrete destination with a uniquely known partition. */
  def withPartitionIds(enabled: Boolean): MeasurementSetup

  /** Includes or omits the consumer group supplied by the operation. Enabled by default. */
  def withConsumerGroup(enabled: Boolean): MeasurementSetup
}

object MeasurementSetup {

  /** Omits destination and partition dimensions and retains the consumer group when available. */
  val default: MeasurementSetup = Impl(_ => None, partitionIdsEnabled = false, consumerGroupEnabled = true)

  private final case class Impl(
      destination: String => Option[KafkaMetrics.Destination],
      partitionIdsEnabled: Boolean,
      consumerGroupEnabled: Boolean
  ) extends MeasurementSetup {
    def withDestinationMapping(f: String => Option[KafkaMetrics.Destination]): MeasurementSetup = copy(destination = f)
    def withPartitionIds(enabled: Boolean): MeasurementSetup = copy(partitionIdsEnabled = enabled)
    def withConsumerGroup(enabled: Boolean): MeasurementSetup = copy(consumerGroupEnabled = enabled)
  }
}
