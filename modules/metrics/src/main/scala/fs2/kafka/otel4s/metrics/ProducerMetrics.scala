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

import cats.effect.Temporal
import fs2.kafka._
import fs2.kafka.otel4s.internal._

/** Producer metric operations without a bound Kafka client. Send duration ends at the first terminal await; evaluating
  * an await again still evaluates the original effect. Abandoned awaits remain unfinished. Empty inputs are passed
  * through without measurements. Successful outer submission counts the supplied records immediately, independently of
  * awaiting. Failed/canceled submissions omit their unknown partial sends; counts carry no broker error outcome.
  */
sealed trait ProducerMetrics[F[_]] {
  def produce[K, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

  /** Records one actual per-record send attempt once its callback or synchronous send failure determines the outcome.
    * This is additive: do not call it for records already counted by [[produce]]. Use it only for separately owned
    * physical send boundaries, excluding serialization failures before send.
    */
  def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit]
}

object ProducerMetrics {
  private[metrics] def create[F[_]: Temporal](
      observation: KafkaObservation[F],
      attempted: (String, Option[Int], Option[Throwable]) => F[Unit]
  ): ProducerMetrics[F] = new ProducerMetrics[F] {
    private val runner = new KafkaOperationRunner[F](observation)
    def produce[K, V](
        records: ProducerRecords[K, V]
    )(send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]): F[F[ProducerResult[K, V]]] =
      runner.send(
        records,
        Temporal[F].pure(
          KafkaPreparedSend(
            Temporal[F].pure(records),
            None,
            cats.arrow.FunctionK.id[F]
          )
        )
      )(send)
    def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      attempted(topic, partition, error)
  }
}
