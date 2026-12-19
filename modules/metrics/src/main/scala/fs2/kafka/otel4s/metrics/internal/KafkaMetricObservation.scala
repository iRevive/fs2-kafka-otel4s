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

import cats.Applicative
import cats.syntax.all._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.metrics.KafkaMetrics

/** Applies metric enablement and dimension policy to operation durations, delivery counts, and send counts. Dimension
  * projection runs only for enabled measurements.
  */
private[otel4s] final class KafkaMetricObservation[F[_]: Applicative](
    metrics: MessagingMetrics[F],
    config: KafkaMetrics.Config
) extends KafkaObservation[F] {
  private val noop = KafkaObservation.noop[F]
  private val dimensionPolicy = new MetricDimensionPolicy(config)

  def deliveryEnabled: Boolean = config.deliveryEnabled

  def durationEnabled(operation: KafkaOperation): Boolean = operation match {
    case KafkaOperation.Process => config.processEnabled
    case KafkaOperation.Send    => config.sendEnabled
    case KafkaOperation.Commit  => config.commitEnabled
    case KafkaOperation.Receive => false // Delivery events are not poll-duration measurements.
  }

  def observer[A](
      operation: KafkaOperation,
      metadata: => KafkaOperationMetadata,
      resultMetadata: A => KafkaOperationMetadata
  ): OperationObserver[F, A] =
    if (!durationEnabled(operation)) noop.observer[A](operation, metadata, resultMetadata)
    else
      metrics.observer[A](
        operation,
        completion => dimensionPolicy.project(completion.result.fold(metadata)(resultMetadata))
      )

  def delivered(counts: => Map[KafkaDestination, Long], group: Option[String]): F[Unit] =
    if (!deliveryEnabled) Applicative[F].unit
    else
      counts.toList.traverse_ { case (destination, count) =>
        metrics.delivered(dimensionPolicy.project(KafkaOperationMetadata(Set(destination), group)), count)
      }

  def submitted(counts: => Map[KafkaDestination, Long]): F[Unit] =
    if (!config.sentCountsEnabled) Applicative[F].unit
    else
      counts.toList.traverse_ { case (destination, count) =>
        metrics.submitted(dimensionPolicy.project(KafkaOperationMetadata(Set(destination))), count)
      }

  def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
    if (!config.sentCountsEnabled) Applicative[F].unit
    else
      metrics.sent(
        dimensionPolicy.project(
          KafkaOperationMetadata(Set(KafkaDestination(topic, partition.filter(_ >= 0).map(_.toString))))
        ),
        error
      )
}
