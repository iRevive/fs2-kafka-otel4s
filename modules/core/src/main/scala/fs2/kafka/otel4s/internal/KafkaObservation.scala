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

package fs2.kafka.otel4s.internal

import cats.Applicative
import cats.arrow.FunctionK

private[otel4s] sealed abstract class KafkaOperation
private[otel4s] object KafkaOperation {
  case object Send extends KafkaOperation
  case object Process extends KafkaOperation
  case object Commit extends KafkaOperation
  case object Receive extends KafkaOperation
}

private[otel4s] final case class KafkaDestination(topic: String, partition: Option[String])
private[otel4s] final case class KafkaOperationMetadata(
    destinations: Set[KafkaDestination],
    group: Option[String] = None
)

/** A signal-neutral bridge used by client instrumentation. Concrete metrics types never enter the tracing module. */
private[otel4s] trait KafkaObservation[F[_]] {
  def durationEnabled(operation: KafkaOperation): Boolean
  def deliveryEnabled: Boolean
  def observer[A](
      operation: KafkaOperation,
      metadata: => KafkaOperationMetadata,
      resultMetadata: A => KafkaOperationMetadata
  ): OperationObserver[F, A]
  def delivered(counts: => Map[KafkaDestination, Long], group: Option[String]): F[Unit]
  def submitted(counts: => Map[KafkaDestination, Long]): F[Unit]
}

private[otel4s] object KafkaObservation {
  def noop[F[_]: Applicative]: KafkaObservation[F] = new KafkaObservation[F] {
    def durationEnabled(operation: KafkaOperation): Boolean = false
    def deliveryEnabled: Boolean = false
    def observer[A](
        operation: KafkaOperation,
        metadata: => KafkaOperationMetadata,
        resultMetadata: A => KafkaOperationMetadata
    ): OperationObserver[F, A] =
      new OperationObserver[F, A] {
        def start(time: OperationStart): F[ObservedOperation[F, A]] =
          Applicative[F].pure(ObservedOperation(FunctionK.id[F], _ => Applicative[F].unit))
      }
    def delivered(counts: => Map[KafkaDestination, Long], group: Option[String]): F[Unit] = Applicative[F].unit
    def submitted(counts: => Map[KafkaDestination, Long]): F[Unit] = Applicative[F].unit
  }
}
