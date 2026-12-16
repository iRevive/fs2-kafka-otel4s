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
package internal

import cats.Parallel
import cats.effect.{Resource, Temporal}
import cats.effect.kernel.instances.spawn
import cats.effect.syntax.monadCancel._
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka._
import org.apache.kafka.clients.consumer.{ConsumerGroupMetadata, OffsetAndMetadata}
import org.apache.kafka.common.{Metric, MetricName, PartitionInfo, TopicPartition}
import org.typelevel.otel4s.{Attribute, Attributes}

/** Records semantic-convention metrics for a producer while delegating every operation to `underlying`. */
private[otel4s] final class MeteredKafkaProducer[F[_], K, V](
    underlying: KafkaProducer.WithSettings[F, K, V],
    instruments: Instruments[F]
)(implicit F: Temporal[F])
    extends KafkaProducer.WithSettings[F, K, V] {

  import Instruments._

  private implicit val parallel: Parallel[F] = spawn.parallelForGenSpawn[F, Throwable]

  override def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] =
    if (records.isEmpty) underlying.produce(records)
    else
      F.monotonic.flatMap { start =>
        def finish(outcome: Resource.ExitCase, result: Option[ProducerResult[K, V]]): F[Unit] =
          F.monotonic.flatMap(end => record(records, result, outcome, end - start))

        underlying
          .produce(records)
          .onCancel(finish(Resource.ExitCase.Canceled, None))
          .onError { case e => finish(Resource.ExitCase.Errored(e), None) }
          .map { ack =>
            ack
              .onCancel(finish(Resource.ExitCase.Canceled, None))
              .attempt
              .flatTap {
                case Right(result) => finish(Resource.ExitCase.Succeeded, Some(result))
                case Left(e)       => finish(Resource.ExitCase.Errored(e), None)
              }
              .rethrow
          }
      }

  private def record(
      records: ProducerRecords[K, V],
      result: Option[ProducerResult[K, V]],
      outcome: Resource.ExitCase,
      duration: scala.concurrent.duration.FiniteDuration
  ): F[Unit] = {
    // Partitions are known after acknowledgement, otherwise only when set explicitly on every record.
    val destinations: List[(String, Option[Int])] =
      result match {
        case Some(acked) if acked.size == records.size =>
          acked.toList.map { case (r, metadata) => r.topic -> Some(metadata.partition) }
        case _ => records.toList.map(r => r.topic -> r.partition)
      }

    val partitions =
      if (destinations.forall(_._2.isDefined)) destinations.flatMap(_._2) else Nil

    val sent =
      destinations.groupBy(identity).toList.traverse_ { case ((topic, partition), group) =>
        instruments.sent(
          group.size.toLong,
          Attributes(Attribute(Keys.DestinationName, topic)) ++
            partition.map(p => Attribute(Keys.DestinationPartitionId, p.toString)),
          outcome
        )
      }

    instruments.recordOperation(
      Operations.Send,
      OperationTypes.Send,
      destination(destinations.map(_._1), partitions),
      duration,
      outcome
    ) >> sent
  }

  override def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
    if (records.isEmpty) underlying.produceTransactionally(records)
    else transaction.surround(produce(records).flatten)

  override def produceAndCommitTransactionally(
      records: TransactionalProducerRecords[F, K, V]
  ): F[ProducerResult[K, V]] =
    if (records.isEmpty) underlying.produceAndCommitTransactionally(records)
    else {
      val grouped =
        records.foldLeft(
          Map.empty[KafkaCommitter[F], (Map[TopicPartition, OffsetAndMetadata], Chunk[ProducerRecord[K, V]])]
        ) { case (acc, recordBatch) =>
          val offset = recordBatch.offset
          val committer = offset.committer
          val (currentOffsets, currentRecords) =
            acc.getOrElse(committer, (Map.empty[TopicPartition, OffsetAndMetadata], Chunk.empty[ProducerRecord[K, V]]))
          val nextOffsets = currentOffsets.updatedWith(offset.topicPartition) {
            case existing @ Some(current) if current.offset >= offset.offsetAndMetadata.offset => existing
            case _ => Some(offset.offsetAndMetadata)
          }
          acc.updated(committer, nextOffsets -> (currentRecords ++ recordBatch.records))
        }

      transaction.surround {
        Chunk.from(grouped.toList).parFlatTraverse { case (committer, (offsets, batch)) =>
          for {
            metadata <- committer.metadata
            result <- produce(batch).flatten
            _ <- sendOffsetsToTransaction(offsets, metadata)
          } yield result
        }
      }
    }

  override def sendOffsetsToTransaction(
      offsets: Map[TopicPartition, OffsetAndMetadata],
      groupMetadata: ConsumerGroupMetadata
  ): F[Unit] =
    underlying.sendOffsetsToTransaction(offsets, groupMetadata)

  override def initTransactions: F[Unit] =
    underlying.initTransactions

  override def transaction: Resource[F, Unit] =
    underlying.transaction

  override def metrics: F[Map[MetricName, Metric]] =
    underlying.metrics

  override def partitionsFor(topic: String): F[List[PartitionInfo]] =
    underlying.partitionsFor(topic)

  override def settings: ProducerSettings[F, K, V] =
    underlying.settings

  override def withSerializers[K2, V2](
      keySerializer: KeySerializer[F, K2],
      valueSerializer: ValueSerializer[F, V2]
  ): KafkaProducer.WithSettings[F, K2, V2] =
    new MeteredKafkaProducer(underlying.withSerializers(keySerializer, valueSerializer), instruments)

  override def toString: String =
    s"MeteredKafkaProducer($underlying)"

}
