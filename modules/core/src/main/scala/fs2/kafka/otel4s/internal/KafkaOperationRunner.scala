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

import cats.effect.Temporal
import cats.syntax.all._
import fs2.kafka.{ConsumerRecord, ProducerRecords, ProducerResult}
import fs2.Chunk

/** Single owner for signal-neutral operation execution. Signal adapters only prepare scopes and observe completion. */
private[otel4s] final class KafkaOperationRunner[F[_]: Temporal](metrics: KafkaObservation[F]) {
  def run[A](
      operation: KafkaOperation,
      metadata: => KafkaOperationMetadata,
      prepareObserver: F[Option[OperationObserver[F, A]]]
  )(fa: F[A]): F[A] =
    prepareObserver.flatMap { preparedObserver =>
      val durationEnabled = metrics.durationEnabled(operation)
      if (preparedObserver.isEmpty && !durationEnabled) fa
      else {
        lazy val operationMetadata = metadata
        lazy val metricObserver = metrics.observer[A](operation, operationMetadata, _ => operationMetadata)
        val observer = preparedObserver match {
          case Some(value) if !durationEnabled => value
          case Some(value)                     => value.followedBy(metricObserver)
          case None                            => metricObserver
        }
        OperationLifecycle.run(observer)(fa)
      }
    }

  def delivered[K, V](records: Chunk[ConsumerRecord[K, V]], group: Option[String]): F[Unit] =
    metrics.delivered(KafkaRecordMetadata.deliveries(records), group)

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
            poll(submit(records)).flatTap(_ => metrics.submitted(KafkaRecordMetadata.submissions(records)))
          }

        def observe(preparedObserver: OperationObserver[F, ProducerResult[K, V]]): F[F[ProducerResult[K, V]]] = {
          lazy val metricObserver = metrics.observer[ProducerResult[K, V]](
            KafkaOperation.Send,
            KafkaRecordMetadata.producer(records),
            result => KafkaRecordMetadata.producerResult(records, result)
          )

          val observer =
            if (metrics.durationEnabled(KafkaOperation.Send)) preparedObserver.followedBy(metricObserver)
            else preparedObserver

          OperationLifecycle.deferred(observer)(prepared.records.flatMap(submitAndCount))
        }

        prepared match {
          case KafkaPreparedSend.Scoped(records, scope) if !metrics.durationEnabled(KafkaOperation.Send) =>
            scope(records.flatMap(submitAndCount).map(await => scope(await)))
          case KafkaPreparedSend.Scoped(_, scope) =>
            observe(OperationObserver.scopeOnly[F, ProducerResult[K, V]](scope))
          case KafkaPreparedSend.Observed(_, observer) =>
            observe(observer)
        }
      }
}
