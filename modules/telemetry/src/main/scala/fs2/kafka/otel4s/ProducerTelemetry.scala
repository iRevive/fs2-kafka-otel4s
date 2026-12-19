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

import cats.Applicative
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
  private[otel4s] def create[F[_]: Applicative](
      tracing: Option[ProducerTracing[F]],
      metrics: Option[ProducerMetrics[F]],
      runner: KafkaOperationRunner[F]
  ): ProducerTelemetry[F] =
    (tracing, metrics) match {
      case (Some(t), Some(m)) => new TracingAndMetrics(t, m, runner)
      case (Some(t), None)    => new TracingOnly(t, runner)
      case (None, Some(m))    => new MetricsOnly(m)
      case (None, None)       => new Passthrough[F]
    }

  private abstract class Tracing[F[_]](
      tracing: ProducerTracing[F],
      runner: KafkaOperationRunner[F]
  ) extends ProducerTelemetry[F] {
    def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] =
      runner.send(records, tracing.prepare(records))(send)

  }

  private final class TracingAndMetrics[F[_]](
      tracing: ProducerTracing[F],
      metrics: ProducerMetrics[F],
      runner: KafkaOperationRunner[F]
  ) extends Tracing[F](tracing, runner) {
    def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      metrics.recordSendAttempt(topic, partition, error)
  }

  private final class TracingOnly[F[_]: Applicative](
      tracing: ProducerTracing[F],
      runner: KafkaOperationRunner[F]
  ) extends Tracing[F](tracing, runner) {
    def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      Applicative[F].unit
  }

  private final class MetricsOnly[F[_]](metrics: ProducerMetrics[F]) extends ProducerTelemetry[F] {
    def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] =
      metrics.produce(records)(send)

    def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      metrics.recordSendAttempt(topic, partition, error)
  }

  private final class Passthrough[F[_]: Applicative] extends ProducerTelemetry[F] {
    def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] = send(records)

    def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      Applicative[F].unit
  }
}
