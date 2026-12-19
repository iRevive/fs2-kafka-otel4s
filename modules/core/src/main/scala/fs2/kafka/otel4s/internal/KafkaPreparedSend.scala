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
import cats.arrow.FunctionK
import fs2.kafka.{ProducerRecords, ProducerResult}

/** Prepared signal state, never an executed business effect. The core runner owns submission and awaiting. Records are
  * transformed inside either a captured scope or the scope acquired by an observer, never both.
  */
private[otel4s] sealed trait KafkaPreparedSend[F[_], K, V] {
  def records: F[ProducerRecords[K, V]]
}

private[otel4s] object KafkaPreparedSend {

  /** Context restoration without an observed span. No lifecycle timing is needed unless metrics are enabled. */
  final case class Scoped[F[_], K, V](
      records: F[ProducerRecords[K, V]],
      scope: F ~> F
  ) extends KafkaPreparedSend[F, K, V]

  /** The observer supplies the operation scope and owns signal finalization. */
  final case class Observed[F[_], K, V](
      records: F[ProducerRecords[K, V]],
      observer: OperationObserver[F, ProducerResult[K, V]]
  ) extends KafkaPreparedSend[F, K, V]

  def unobserved[F[_]: Applicative, K, V](records: ProducerRecords[K, V]): KafkaPreparedSend[F, K, V] =
    Scoped(Applicative[F].pure(records), FunctionK.id[F])
}
