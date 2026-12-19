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
