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
import cats.effect.Temporal
import org.typelevel.otel4s.metrics.MeterProvider
import fs2.kafka.otel4s.metrics.BuildInfo
import cats.syntax.all._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.metrics.{KafkaMetrics, Measurement, MetricContext, MetricDestination}

/** Applies measurement selection and dimension policy to operation durations, delivery counts, and send counts.
  * Dimension projection runs only for retained measurements.
  */
private[otel4s] final class KafkaMetricObservation[F[_]: Applicative](
    metrics: MessagingMetrics[F],
    config: KafkaMetrics.Config
) extends KafkaObservation[F] {
  private val noop = KafkaObservation.noop[F]
  private val dimensionPolicy = new MetricDimensionPolicy(config)

  private def dimensions(measurement: Measurement, metadata: KafkaOperationMetadata): Option[MetricDimensions] = {
    val context = MetricContext(
      measurement,
      metadata.destinations.map(d => MetricDestination(d.topic, d.partition.flatMap(_.toIntOption))),
      metadata.group
    )
    config.measurementSetup(context).map(dimensionPolicy.project(metadata, _))
  }

  private def durationMeasurement(operation: KafkaOperation): Measurement = operation match {
    case KafkaOperation.Process => Measurement.ProcessDuration
    case KafkaOperation.Send    => Measurement.SendDuration
    case KafkaOperation.Commit  => Measurement.CommitDuration
    case KafkaOperation.Receive => Measurement.DeliveredMessages
  }

  def deliveryEnabled: Boolean = true

  // The policy needs completion metadata, so duration tracking remains active even when the policy suppresses writes.
  def durationEnabled(operation: KafkaOperation): Boolean = operation match {
    case KafkaOperation.Process => true
    case KafkaOperation.Send    => true
    case KafkaOperation.Commit  => true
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
        completion => dimensions(durationMeasurement(operation), completion.result.fold(metadata)(resultMetadata))
      )

  def delivered(counts: => Map[KafkaDestination, Long], group: Option[String]): F[Unit] =
    counts.toList.traverse_ { case (destination, count) =>
      dimensions(Measurement.DeliveredMessages, KafkaOperationMetadata(Set(destination), group))
        .traverse_(metrics.delivered(_, count))
    }

  def submitted(counts: => Map[KafkaDestination, Long]): F[Unit] =
    counts.toList.traverse_ { case (destination, count) =>
      dimensions(Measurement.SubmittedMessages, KafkaOperationMetadata(Set(destination)))
        .traverse_(metrics.submitted(_, count))
    }

  def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
    dimensions(
      Measurement.SendAttempt,
      KafkaOperationMetadata(Set(KafkaDestination(topic, partition.filter(_ >= 0).map(_.toString))))
    ).traverse_(metrics.sent(_, error))
}

private[otel4s] object KafkaMetricObservation {
  def create[F[_]: Temporal: MeterProvider](config: KafkaMetrics.Config): F[KafkaMetricObservation[F]] =
    MeterProvider[F]
      .meter("fs2.kafka")
      .withVersion(BuildInfo.version)
      .get
      .flatMap(MessagingMetrics.create[F])
      .map(new KafkaMetricObservation[F](_, config))
}
