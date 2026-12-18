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
import fs2.kafka.{ProducerRecords, ProducerResult}

/** Executes prepared sends while preserving submission and acknowledgment as separate stages. */
private[otel4s] final class KafkaOperationRunner[F[_]: Temporal] {
  def send[K, V](records: ProducerRecords[K, V], prepare: => F[KafkaPreparedSend[F, K, V]])(
      submit: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]] =
    if (records.isEmpty) submit(records)
    else
      Temporal[F].unit.flatMap(_ => prepare).flatMap {
        case KafkaPreparedSend.Scoped(prepared, scope) =>
          scope(prepared.flatMap(submit).map(await => scope(await)))
        case KafkaPreparedSend.Observed(prepared, observer) =>
          OperationLifecycle.deferred(observer)(prepared.flatMap(submit))
      }
}
