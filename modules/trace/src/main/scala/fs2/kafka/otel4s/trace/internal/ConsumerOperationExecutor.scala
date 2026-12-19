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

package fs2.kafka.otel4s.trace.internal

import cats.effect.Temporal
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka.ConsumerRecord
import fs2.kafka.otel4s.internal.{KafkaConsumerOperations, OperationLifecycle, OperationObserver}
import fs2.kafka.otel4s.trace.{ConsumerMetadata, KafkaMessageKey}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

/** Resolves metadata and executes tracing operations for both the public span facade and managed consumer clients. */
private[otel4s] final class ConsumerOperationExecutor[F[_]: Temporal](
    metadata: ConsumerMetadata.Provider[F],
    tracing: ConsumerTracing[F]
) { self =>
  private def run[A](prepare: ConsumerMetadata => F[Option[OperationObserver[F, A]]])(fa: F[A]): F[A] =
    metadata.get.flatMap(prepare).flatMap {
      case Some(observer) => OperationLifecycle.run(observer)(fa)
      case None           => fa
    }

  def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa else run[A](tracing.receive[K, V, A](records, _))(fa)

  def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
    run[A](tracing.process[K, V, A](record, _))(fa)

  def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa else run[A](tracing.processBatch[K, V, A](records, _))(fa)

  def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa else run[A](tracing.commit[K, V, A](records, _))(fa)

  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
    if (offsets.isEmpty) fa else run[A](tracing.commitOffsets[A](offsets, _))(fa)

  def bind[K: KafkaMessageKey, V]: KafkaConsumerOperations[F, K, V] =
    new KafkaConsumerOperations[F, K, V] {
      def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = self.process(record)(fa)
      def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        self.processBatch(records)(fa)
      def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = self.receive(records)(fa)
      def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = self.commit(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        self.commitOffsets(offsets)(fa)
    }
}
