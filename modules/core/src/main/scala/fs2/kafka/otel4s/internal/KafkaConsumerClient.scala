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

package fs2.kafka.otel4s.internal

import cats.Parallel
import cats.effect.Concurrent
import cats.effect.kernel.instances.spawn
import cats.syntax.all._
import fs2.{Chunk, Stream}
import fs2.kafka._
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow

/** Bound primitives supplied by signal adapters. These methods do not own stream delivery or commits. */
private[otel4s] trait KafkaConsumerOperations[F[_], K, V] {
  def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commitOffsets[A](
      offsets: Map[org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata]
  )(fa: F[A]): F[A]
}

/** Owns one delivery boundary, handler execution, and commit after successful processing for each managed chunk. */
private[otel4s] final class KafkaConsumerClient[F[_]: Concurrent, K, V](
    underlying: KafkaConsumer[F, K, V],
    operations: KafkaConsumerOperations[F, K, V]
) {
  private implicit val parallel: Parallel[F] = spawn.parallelForGenSpawn[F, Throwable]
  def consumeChunk(
      chunkProcessor: Chunk[ConsumerRecord[K, V]] => F[CommitNow]
  ): F[Nothing] = {
    def handleChunk(chunk: Chunk[CommittableConsumerRecord[F, K, V]]): F[Unit] = {
      val (offsets, records) = offsetsAndRecords(chunk)

      operations.receive(chunk.map(_.record))(Concurrent[F].unit) >> operations.processBatch(records)(
        chunkProcessor(records)
      ) >>
        operations.commit(records)(offsets.commit)
    }

    handleChunkImpl(handleChunk)
  }

  def consumeRecord[A](recordProcessor: ConsumerRecord[K, V] => F[A]): F[Nothing] = {
    def handleChunk(chunk: Chunk[CommittableConsumerRecord[F, K, V]]): F[Unit] = {
      val (offsets, records) = offsetsAndRecords(chunk)

      operations.receive(chunk.map(_.record))(Concurrent[F].unit) >>
        records.traverseVoid(record => operations.process(record)(recordProcessor(record))) >>
        operations.commit(records)(offsets.commit)
    }

    handleChunkImpl(handleChunk)
  }

  private def offsetsAndRecords(
      chunk: Chunk[CommittableConsumerRecord[F, K, V]]
  ): (CommittableOffsetBatch[F], Chunk[ConsumerRecord[K, V]]) =
    chunk.mapAccumulate(CommittableOffsetBatch.empty[F])((offsetBatch, committableRecord) =>
      (offsetBatch.updated(committableRecord.offset), committableRecord.record)
    )

  private def handleChunkImpl(handleChunk: Chunk[CommittableConsumerRecord[F, K, V]] => F[Unit]) =
    underlying.partitionedStream
      .map(_.chunks.evalMap(handleChunk))
      .parJoinUnbounded
      .drain
      .compile
      .onlyOrError

  def records[A](
      f: CommittableConsumerRecord[F, K, V] => F[A]
  ): Stream[F, A] =
    underlying.partitionedStream
      .map(
        _.chunks
          .flatMap { chunk =>
            Stream
              .eval(operations.receive(chunk.map(_.record))(Concurrent[F].pure(chunk)))
              .flatMap(records => Stream.chunk(records).evalMap(record => operations.process(record.record)(f(record))))
          }
      )
      .parJoinUnbounded

}

private[otel4s] object KafkaConsumerOperations {
  def noop[F[_], K, V]: KafkaConsumerOperations[F, K, V] = new KafkaConsumerOperations[F, K, V] {
    def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = fa
    def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
    def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
    def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
    def commitOffsets[A](
        offsets: Map[org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata]
    )(fa: F[A]): F[A] = fa
  }
}
