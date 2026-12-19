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

import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.trace.KafkaMessageKey
import fs2.kafka.otel4s.trace.internal.ConsumerOperationExecutor
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

/** Consumer operations without a bound client. Processing does not deliver or commit records; receive counts delivery
  * once per invocation. Empty batches and offset maps evaluate the supplied effect directly.
  */
sealed trait ConsumerTelemetry[F[_]] {
  def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]

  final def process[K: KafkaMessageKey, V, A](record: CommittableConsumerRecord[F, K, V])(fa: F[A]): F[A] =
    process(record.record)(fa)

  final def receiveCommittable[K: KafkaMessageKey, V, A](records: Chunk[CommittableConsumerRecord[F, K, V]])(
      fa: F[A]
  ): F[A] = receive(records.map(_.record))(fa)
}

object ConsumerTelemetry {
  private[otel4s] def fromExecutor[F[_]](executor: ConsumerOperationExecutor[F]): ConsumerTelemetry[F] =
    new ConsumerTelemetry[F] {
      def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
        executor.process(record)(fa)
      def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        executor.processBatch(records)(fa)
      def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        executor.receive(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        executor.commitOffsets(offsets)(fa)
    }
}
