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

/** Metadata available when selecting a measurement's setup.
  *
  * Duration contexts describe the complete operation. Send durations use acknowledgment coordinates on success and
  * input coordinates on failure or cancellation. Count contexts describe one input destination bucket at submission or
  * delivery, or one explicit send attempt. Keys, offsets, outcomes, and measurement values are intentionally absent.
  */
sealed trait MetricContext {
  def measurement: Measurement
  def destinations: Set[MetricDestination]
  def consumerGroup: Option[String]
}

object MetricContext {
  private[metrics] def apply(
      measurement: Measurement,
      destinations: Set[MetricDestination],
      consumerGroup: Option[String]
  ): MetricContext = Impl(measurement, destinations, consumerGroup)

  private final case class Impl(
      measurement: Measurement,
      destinations: Set[MetricDestination],
      consumerGroup: Option[String]
  ) extends MetricContext
}
