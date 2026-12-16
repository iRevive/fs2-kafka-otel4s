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

import cats.effect.Concurrent
import fs2.{Chunk, Stream}
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.internal.{KafkaConsumerClient, KafkaConsumerOperations}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata

/** A consumer handle. Managed consume methods count delivery before handlers and commit only after successful
  * processing. Primitive process/commit methods do not count delivery or add commits. Primitive receive marks an
  * explicit delivery boundary; do not combine it with another receive wrapper for the same delivery. Raw underlying
  * operations add no telemetry. Receive spans are delivery boundaries, not measured Java poll latency.
  */
sealed trait InstrumentedKafkaConsumer[F[_], K, V] {
  def underlying: KafkaConsumer[F, K, V]
  def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]
  def consumeChunk(f: Chunk[ConsumerRecord[K, V]] => F[CommitNow]): F[Nothing]
  def consumeRecord[A](f: ConsumerRecord[K, V] => F[A]): F[Nothing]
  def records[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A]
}

object InstrumentedKafkaConsumer {
  private[otel4s] def create[F[_]: Concurrent, K, V](
      raw: KafkaConsumer[F, K, V],
      operations: KafkaConsumerOperations[F, K, V]
  ): InstrumentedKafkaConsumer[F, K, V] =
    new Impl(raw, operations)

  private final class Impl[F[_]: Concurrent, K, V](
      val underlying: KafkaConsumer[F, K, V],
      operations: KafkaConsumerOperations[F, K, V]
  ) extends InstrumentedKafkaConsumer[F, K, V] {
    private val client = new KafkaConsumerClient(underlying, operations)
    def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = operations.process(record)(fa)
    def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = operations.processBatch(records)(fa)
    def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = operations.receive(records)(fa)
    def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
      operations.commitOffsets(offsets)(fa)
    def consumeChunk(f: Chunk[ConsumerRecord[K, V]] => F[CommitNow]): F[Nothing] = client.consumeChunk(f)
    def consumeRecord[A](f: ConsumerRecord[K, V] => F[A]): F[Nothing] = client.consumeRecord(f)
    def records[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A] = client.records(f)
  }
}
