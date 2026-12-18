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
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.internal._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import cats.syntax.all._

/** Consumer metric operations bound to one group. No Kafka client or tracing capability is required. Processing and
  * commits do not imply delivery; receive counts delivery before evaluating its effect. Empty inputs evaluate the
  * supplied effect without recording telemetry.
  */
sealed trait ConsumerMetrics[F[_]] {
  def process[K, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  final def process[K, V, A](record: CommittableConsumerRecord[F, K, V])(fa: F[A]): F[A] = process(record.record)(fa)
  final def receiveCommittable[K, V, A](records: Chunk[CommittableConsumerRecord[F, K, V]])(fa: F[A]): F[A] =
    receive(records.map(_.record))(fa)
  def processBatch[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]
  private[otel4s] def commit[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]

  private[otel4s] final def bind[K, V]: KafkaConsumerOperations[F, K, V] =
    new KafkaConsumerOperations[F, K, V] {
      def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = ConsumerMetrics.this.process(record)(fa)
      def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        ConsumerMetrics.this.processBatch(records)(fa)
      def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = ConsumerMetrics.this.receive(records)(fa)
      def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = ConsumerMetrics.this.commit(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        ConsumerMetrics.this.commitOffsets(offsets)(fa)
    }

}

object ConsumerMetrics {
  private[otel4s] def create[F[_]: Temporal](
      observation: KafkaObservation[F],
      groupId: Option[String]
  ): ConsumerMetrics[F] =
    new ConsumerMetrics[F] {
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
      private[otel4s] def commit[K, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        if (records.isEmpty) fa else run(KafkaOperation.Commit, KafkaRecordMetadata.consumer(records, groupId))(fa)
    }
}
