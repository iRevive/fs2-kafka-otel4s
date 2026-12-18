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

import cats.{Applicative, ~>}
import cats.effect.Temporal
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

private[otel4s] object KafkaPreparedSend {
  def unobserved[F[_]: Applicative, K, V](records: ProducerRecords[K, V]): KafkaPreparedSend[F, K, V] =
    scoped(Applicative[F].pure(records), cats.arrow.FunctionK.id[F])

  def scoped[F[_], K, V](records: F[ProducerRecords[K, V]], scope: F ~> F): KafkaPreparedSend[F, K, V] =
    KafkaPreparedSend(records, None, scope)

  def observed[F[_], K, V](
      records: F[ProducerRecords[K, V]],
      observer: OperationObserver[F, ProducerResult[K, V]]
  ): KafkaPreparedSend[F, K, V] =
    KafkaPreparedSend(records, Some(observer), cats.arrow.FunctionK.id[F])
}

/** Single owner for signal-neutral operation execution. Signal adapters only prepare scopes and observe completion. */
private[otel4s] final class KafkaOperationRunner[F[_]: Temporal](observation: KafkaObservation[F]) {
  def run[A](operation: KafkaOperation, metadata: => KafkaOperationMetadata, trace: F[Option[OperationObserver[F, A]]])(
      fa: F[A]
  ): F[A] =
    trace.flatMap { tracing =>
      if (tracing.isEmpty && !observation.durationEnabled(operation)) fa
      else {
        lazy val metrics = observation.observer[A](operation, metadata, _ => metadata)
        val observer = tracing match {
          case Some(value) if !observation.durationEnabled(operation) => value
          case Some(value)                                            => value.followedBy(metrics)
          case None                                                   => metrics
        }
        OperationLifecycle.run(observer)(fa)
      }
    }

  def delivered[K, V](records: Chunk[ConsumerRecord[K, V]], group: Option[String]): F[Unit] =
    observation.delivered(KafkaRecordMetadata.deliveries(records), group)

  def send[K, V](records: ProducerRecords[K, V], prepare: => F[KafkaPreparedSend[F, K, V]])(
      submit: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]] =
    if (records.isEmpty) submit(records)
    else
      Temporal[F].unit.flatMap(_ => prepare).flatMap { prepared =>
        // Once submission succeeds, record its count before transferring ownership to the await.
        // Failed/canceled submissions can have partial sends, whose count is unknown.
        def submitAndCount(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] =
          Temporal[F].uncancelable { poll =>
            poll(submit(records)).flatTap(_ => observation.submitted(KafkaRecordMetadata.submissions(records)))
          }
        if (prepared.observer.isEmpty && !observation.durationEnabled(KafkaOperation.Send))
          prepared.scope(prepared.records.flatMap(submitAndCount).map(await => prepared.scope(await)))
        else {
          lazy val metrics = observation.observer[ProducerResult[K, V]](
            KafkaOperation.Send,
            KafkaRecordMetadata.producer(records),
            result => KafkaRecordMetadata.producerResult(records, result)
          )
          val scoped = prepared.observer.getOrElse(OperationObserver.scopeOnly[F, ProducerResult[K, V]](prepared.scope))
          val observer = if (observation.durationEnabled(KafkaOperation.Send)) scoped.followedBy(metrics) else scoped
          OperationLifecycle.deferred(observer)(
            prepared.records.flatMap(submitAndCount)
          )
        }
      }
}
