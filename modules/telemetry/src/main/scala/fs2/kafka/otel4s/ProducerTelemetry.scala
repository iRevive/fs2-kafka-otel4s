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

package fs2.kafka.otel4s

import cats.effect.Temporal
import fs2.kafka._
import fs2.kafka.otel4s.internal.KafkaOperationRunner
import fs2.kafka.otel4s.metrics.ProducerMetrics
import fs2.kafka.otel4s.trace.KafkaMessageKey
import fs2.kafka.otel4s.trace.internal.ProducerTracing

/** Producer operation instrumentation without a bound client. The callback must publish the supplied prepared records
  * so tracing headers are propagated. Submission transfers completion ownership to the returned await; only its first
  * terminal evaluation completes telemetry. No background acknowledgment is started.
  */
sealed trait ProducerTelemetry[F[_]] {
  def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

  /** Additive actual-send hook for separately owned physical sends. Do not recount records observed by [[produce]]. */
  def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit]
}

object ProducerTelemetry {
  private[otel4s] def create[F[_]: Temporal](
      tracing: Option[ProducerTracing[F]],
      metrics: Option[ProducerMetrics[F]],
      runner: KafkaOperationRunner[F]
  ): ProducerTelemetry[F] =
    new ProducerTelemetry[F] {
      def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
          send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
      ): F[F[ProducerResult[K, V]]] =
        tracing match {
          case Some(value) => runner.send(records, value.prepare(records))(send)
          case None        => metrics.fold(send(records))(_.produce(records)(send))
        }
      def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
        metrics.fold(Temporal[F].unit)(_.recordSendAttempt(topic, partition, error))
    }
}
