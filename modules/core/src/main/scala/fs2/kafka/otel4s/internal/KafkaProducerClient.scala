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
import fs2.Chunk
import fs2.kafka._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata

/** Owns transactions around the configured logical send boundary. Transaction completion is separate from send
  * completion.
  */
private[otel4s] final class KafkaProducerClient[F[_]: Concurrent, K, V](
    underlying: KafkaProducer.WithSettings[F, K, V],
    send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
) {
  KafkaProducerClient.requireRaw(underlying)
  private implicit val parallel: Parallel[F] = spawn.parallelForGenSpawn[F, Throwable]
  def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] = send(records)
  def produceAndCommitTransactionally(
      records: TransactionalProducerRecords[F, K, V]
  ): F[ProducerResult[K, V]] = {
    if (records.isEmpty) {
      underlying.produceAndCommitTransactionally(records)
    } else {
      val grouped =
        records.foldLeft(
          Map.empty[
            KafkaCommitter[F],
            (Map[TopicPartition, OffsetAndMetadata], Chunk[ProducerRecord[K, V]])
          ]
        ) { case (acc, recordBatch) =>
          val offset = recordBatch.offset
          val committer = offset.committer
          val nextOffsets = acc
            .get(committer)
            .map(_._1)
            .getOrElse(Map.empty)
            .updatedWith(offset.topicPartition) {
              case existing @ Some(current) if current.offset >= offset.offsetAndMetadata.offset =>
                existing
              case Some(_) | None =>
                Some(offset.offsetAndMetadata)
            }
          val nextRecords =
            acc.get(committer).map(_._2).getOrElse(Chunk.empty) ++ recordBatch.records

          acc.updated(committer, nextOffsets -> nextRecords)
        }

      underlying.transaction.surround {
        Chunk
          .from(grouped.toList)
          .parFlatTraverse { case (committer, offsets) =>
            for {
              metadata <- committer.metadata
              result <- produce(offsets._2).flatten
              _ <- underlying.sendOffsetsToTransaction(offsets._1, metadata)
            } yield result
          }
      }
    }
  }

  def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
    if (records.isEmpty) {
      underlying.produceTransactionally(records)
    } else {
      underlying.transaction.surround(produce(records).flatten)
    }

}

/** Marks library-bound producers so another binding cannot silently install a second lifecycle owner. */
private[otel4s] trait KafkaProducerBinding {
  def hasInstrumentation: Boolean = true
}

private[otel4s] object KafkaProducerClient {
  def requireRaw(producer: Any): Unit =
    require(
      !(producer match {
        case bound: KafkaProducerBinding => bound.hasInstrumentation
        case _                           => false
      }),
      "Producer is already instrumented. Bind the original raw client once; use KafkaTelemetry for both signals."
    )
}
