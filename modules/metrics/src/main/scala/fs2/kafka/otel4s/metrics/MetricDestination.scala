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

/** A topic and its associated partition, when known. Unknown partitions are represented by `None`. */
sealed trait MetricDestination {
  def topic: String
  def partition: Option[Int]
}

object MetricDestination {
  def apply(topic: String, partition: Option[Int]): MetricDestination =
    Impl(topic, partition)

  private final case class Impl(topic: String, partition: Option[Int]) extends MetricDestination
}
