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
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.internal.{KafkaConsumerOperations, KafkaObservation, KafkaOperation}
import fs2.kafka.otel4s.trace.{ConsumerMetadata, KafkaMessageKey}
import fs2.kafka.otel4s.trace.internal.{ConsumerOperationExecutor, ConsumerTracing}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

/** Consumer operation instrumentation without a bound client. Processing does not deliver or commit records; receive
  * counts delivery once per invocation. Empty batches and offset maps evaluate the supplied effect directly.
  */
sealed trait ConsumerTelemetry[F[_]] {
  def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  final def process[K: KafkaMessageKey, V, A](record: CommittableConsumerRecord[F, K, V])(fa: F[A]): F[A] =
    process(record.record)(fa)
  def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  final def receiveCommittable[K: KafkaMessageKey, V, A](records: Chunk[CommittableConsumerRecord[F, K, V]])(
      fa: F[A]
  ): F[A] =
    receive(records.map(_.record))(fa)
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]
  private[otel4s] def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]

  private[otel4s] final def bind[K: KafkaMessageKey, V]: KafkaConsumerOperations[F, K, V] =
    new KafkaConsumerOperations[F, K, V] {
      def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = ConsumerTelemetry.this.process(record)(fa)
      def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        ConsumerTelemetry.this.processBatch(records)(fa)
      def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = ConsumerTelemetry.this.receive(records)(fa)
      def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = ConsumerTelemetry.this.commit(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        ConsumerTelemetry.this.commitOffsets(offsets)(fa)
    }
}

object ConsumerTelemetry {
  private[otel4s] def create[F[_]: Temporal](
      metadata: ConsumerMetadata.Provider[F],
      tracing: Option[ConsumerTracing[F]],
      observation: KafkaObservation[F],
      observesMetric: KafkaOperation => Boolean
  ): ConsumerTelemetry[F] =
    new ConsumerOperationExecutor[F](metadata, tracing, observation, observesMetric) with ConsumerTelemetry[F]
}
