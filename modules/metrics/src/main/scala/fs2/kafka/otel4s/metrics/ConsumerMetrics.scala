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

import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.metrics.internal.ConsumerMetricExecutor
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata

/** Consumer metric operations bound to one group. No Kafka client or tracing capability is required. Processing and
  * commits do not imply delivery; receive counts delivery before evaluating its effect. Empty inputs evaluate the
  * supplied effect without recording telemetry.
  */
sealed trait ConsumerMetrics[F[_]] {
  def process[K, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  def processBatch[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]

  final def process[K, V, A](record: CommittableConsumerRecord[F, K, V])(fa: F[A]): F[A] =
    process(record.record)(fa)

  final def receiveCommittable[K, V, A](records: Chunk[CommittableConsumerRecord[F, K, V]])(fa: F[A]): F[A] =
    receive(records.map(_.record))(fa)
}

object ConsumerMetrics {
  private[otel4s] def fromExecutor[F[_]](executor: ConsumerMetricExecutor[F]): ConsumerMetrics[F] =
    new ConsumerMetrics[F] {
      def process[K, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
        executor.process(record)(fa)
      def processBatch[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        executor.processBatch(records)(fa)
      def receive[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        executor.receive(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        executor.commitOffsets(offsets)(fa)
    }
}
