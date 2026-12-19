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

package fs2.kafka.otel4s.metrics.internal

import cats.effect.Temporal
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka.ConsumerRecord
import fs2.kafka.otel4s.internal._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata

/** Executes configured metric operations for the public facade and managed consumer clients. */
private[otel4s] final class ConsumerMetricExecutor[F[_]: Temporal](
    observation: KafkaObservation[F],
    groupId: Option[String]
) { self =>
  private val runner = new KafkaOperationRunner[F](observation)

  private def run[A](operation: KafkaOperation, metadata: => KafkaOperationMetadata)(fa: F[A]): F[A] =
    runner.run(operation, metadata, Temporal[F].pure(Option.empty[OperationObserver[F, A]]))(fa)

  def process[K, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
    processBatch(Chunk.singleton(record))(fa)

  def processBatch[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa else run(KafkaOperation.Process, KafkaRecordMetadata.consumer(records, groupId))(fa)

  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
    if (offsets.isEmpty) fa else run(KafkaOperation.Commit, KafkaRecordMetadata.offsets(offsets, groupId))(fa)

  def receive[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    runner.delivered(records, groupId) *> fa

  def commit[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa else run(KafkaOperation.Commit, KafkaRecordMetadata.consumer(records, groupId))(fa)

  def bind[K, V]: KafkaConsumerOperations[F, K, V] =
    new KafkaConsumerOperations[F, K, V] {
      def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = self.process(record)(fa)
      def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = self.processBatch(records)(fa)
      def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = self.receive(records)(fa)
      def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = self.commit(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        self.commitOffsets(offsets)(fa)
    }
}
