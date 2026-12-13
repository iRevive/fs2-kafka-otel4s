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

import cats.~>
import cats.effect.{Clock, Concurrent, Resource}
import cats.syntax.all._
import fs2.kafka.{ConsumerRecord, ProducerRecords, ProducerResult}
import fs2.Chunk

/** Prepared signal state, never an executed business effect. The core runner owns submission and awaiting. Preparation
  * captures caller context; records are transformed only inside the acquired operation scope.
  */
private[otel4s] final case class KafkaPreparedSend[F[_], K, V](
    records: F[ProducerRecords[K, V]],
    observer: Option[OperationObserver[F, ProducerResult[K, V]]],
    scope: F ~> F
)

/** Single owner for signal-neutral operation execution. Signal adapters only prepare scopes and observe completion. */
private[otel4s] final class KafkaOperationRunner[F[_]: Concurrent: Clock](observation: KafkaObservation[F]) {
  def run[A](operation: KafkaOperation, metadata: => KafkaOperationMetadata, trace: F[Option[OperationObserver[F, A]]])(
      fa: F[A]
  ): F[A] =
    trace.flatMap { tracing =>
      if (tracing.isEmpty && !observation.enabled(operation)) fa
      else {
        lazy val metrics = observation.observer[A](operation, metadata, _ => metadata)
        val observer = tracing match {
          case Some(value) if !observation.enabled(operation) => value
          case Some(value)                                    => value.followedBy(metrics)
          case None                                           => metrics
        }
        OperationLifecycle.run(OperationObserver.resource(observer))(fa)
      }
    }

  def delivered[K, V](records: Chunk[ConsumerRecord[K, V]], group: Option[String]): F[Unit] =
    observation.delivered(KafkaRecordMetadata.deliveries(records), group)

  def send[K, V](records: ProducerRecords[K, V], prepare: => F[KafkaPreparedSend[F, K, V]])(
      submit: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]] =
    if (records.isEmpty) submit(records)
    else
      Concurrent[F].unit.flatMap(_ => prepare).flatMap { prepared =>
        if (prepared.observer.isEmpty && !observation.enabled(KafkaOperation.Send))
          prepared.scope(prepared.records.flatMap(submit).map(await => prepared.scope(await)))
        else {
          lazy val metrics = observation.observer[ProducerResult[K, V]](
            KafkaOperation.Send,
            KafkaRecordMetadata.producer(records),
            result => KafkaRecordMetadata.producerResult(records, result)
          )
          val scoped = prepared.observer.getOrElse(new OperationObserver[F, ProducerResult[K, V]] {
            def start(time: OperationStart): Resource[F, ObservedOperation[F, ProducerResult[K, V]]] =
              Resource.pure(ObservedOperation(prepared.scope, _ => Concurrent[F].unit))
          })
          val observer = if (observation.enabled(KafkaOperation.Send)) scoped.followedBy(metrics) else scoped
          OperationLifecycle.deferred(OperationObserver.resource(observer))(
            prepared.records.flatMap(submit)
          )
        }
      }
}
