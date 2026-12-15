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

import java.util.concurrent.ConcurrentHashMap

import scala.collection.immutable.SortedSet
import scala.concurrent.duration.FiniteDuration
import scala.util.matching.Regex

import cats.{Foldable, Reducible}
import cats.data.NonEmptySet
import cats.effect.Temporal
import cats.syntax.all._
import fs2.{Chunk, Stream}
import fs2.kafka._
import fs2.kafka.otel4s.metrics.internal.Instruments
import org.apache.kafka.clients.consumer.{ConsumerConfig, ConsumerGroupMetadata, OffsetAndMetadata, OffsetAndTimestamp}
import org.apache.kafka.common.{Metric, MetricName, PartitionInfo, TopicPartition}
import org.typelevel.otel4s.Attributes

/** A [[fs2.kafka.KafkaConsumer]] that records OpenTelemetry messaging metrics.
  *
  * The consumer records metrics without changes to consumption code:
  *
  *   - `messaging.client.consumed.messages` for every chunk emitted by `stream`, `partitionedStream`, and
  *     `partitionsMapStream`, and so for `records` and `consumeChunk`;
  *   - `messaging.client.operation.duration` with `messaging.operation.type=settle` for offset commits, both through
  *     the committable offsets of emitted records and through `commitSync` / `commitAsync`.
  *
  * The `process` boundary lives in application code, so `messaging.process.duration` is recorded only around effects
  * wrapped with [[process]] or [[processBatch]].
  *
  * Because it is a `KafkaConsumer`, a metered consumer can be traced too:
  * {{{
  * val traced = kafkaTracer.consumer(kafkaMetrics.consumer(consumer))
  * }}}
  */
sealed abstract class MeteredKafkaConsumer[F[_], K, V] extends KafkaConsumer[F, K, V] {

  /** The consumer this handle delegates to. */
  def underlying: KafkaConsumer[F, K, V]

  /** Records `messaging.process.duration` for processing a single record. */
  def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]

  /** Records one `messaging.process.duration` measurement for processing a chunk of records. */
  def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]

}

object MeteredKafkaConsumer {

  final private[otel4s] class Impl[F[_], K, V](
      override val underlying: KafkaConsumer[F, K, V],
      instruments: Instruments[F]
  )(implicit F: Temporal[F])
      extends MeteredKafkaConsumer[F, K, V] {

    import Instruments._

    private val group: Attributes = consumerGroup(underlying.settings.properties.get(ConsumerConfig.GROUP_ID_CONFIG))

    // One metered committer per underlying committer keeps offset batching intact.
    private val committers = new ConcurrentHashMap[KafkaCommitter[F], KafkaCommitter[F]]()

    override def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
      instruments.process(destination(List(record.topic), List(record.partition)) ++ group)(fa)

    override def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      instruments.process(destination(records.map(_.topic).toList, records.map(_.partition).toList) ++ group)(fa)

    override def stream: Stream[F, CommittableConsumerRecord[F, K, V]] =
      metered(underlying.stream)

    override def partitionedStream: Stream[F, Stream[F, CommittableConsumerRecord[F, K, V]]] =
      underlying.partitionedStream.map(metered)

    override def partitionsMapStream: Stream[F, Map[TopicPartition, Stream[F, CommittableConsumerRecord[F, K, V]]]] =
      underlying.partitionsMapStream.map(_.view.mapValues(metered).toMap)

    override def commitAsync(offsets: Map[TopicPartition, OffsetAndMetadata]): F[Unit] =
      settle(offsets)(underlying.commitAsync(offsets))

    override def commitSync(offsets: Map[TopicPartition, OffsetAndMetadata]): F[Unit] =
      settle(offsets)(underlying.commitSync(offsets))

    private def metered(
        records: Stream[F, CommittableConsumerRecord[F, K, V]]
    ): Stream[F, CommittableConsumerRecord[F, K, V]] =
      records.chunks.flatMap { chunk =>
        Stream.exec(consumed(chunk)) ++ Stream.chunk(chunk.map(meteredRecord))
      }

    private def consumed(chunk: Chunk[CommittableConsumerRecord[F, K, V]]): F[Unit] =
      chunk.toList
        .groupBy(r => (r.record.topic, r.record.partition))
        .toList
        .traverse_ { case ((topic, partition), records) =>
          instruments.consumed(records.size.toLong, destination(List(topic), List(partition)) ++ group)
        }

    private def meteredRecord(record: CommittableConsumerRecord[F, K, V]): CommittableConsumerRecord[F, K, V] = {
      val offset = record.offset
      CommittableConsumerRecord(
        record.record,
        CommittableOffset(offset.topicPartition, offset.offsetAndMetadata, meteredCommitter(offset.committer))
      )
    }

    private def meteredCommitter(committer: KafkaCommitter[F]): KafkaCommitter[F] =
      committers.computeIfAbsent(
        committer,
        _ => KafkaCommitter[F](offsets => settle(offsets)(committer.commit(offsets)), committer.metadata)
      )

    private def settle[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] = {
      val partitions = offsets.keys.toList
      instruments.operation(
        Operations.Commit,
        OperationTypes.Settle,
        destination(partitions.map(_.topic), partitions.map(_.partition)) ++ group
      )(fa)
    }

    override def settings: ConsumerSettings[F, K, V] = underlying.settings
    override def stopConsuming: F[Unit] = underlying.stopConsuming
    override def terminate: F[Unit] = underlying.terminate
    override def awaitTermination: F[Unit] = underlying.awaitTermination
    override def metrics: F[Map[MetricName, Metric]] = underlying.metrics

    override def assignment: F[SortedSet[TopicPartition]] = underlying.assignment
    override def assignmentStream: Stream[F, SortedSet[TopicPartition]] = underlying.assignmentStream
    override def assign(partitions: NonEmptySet[TopicPartition]): F[Unit] = underlying.assign(partitions)
    override def assign(topic: String): F[Unit] = underlying.assign(topic)

    override def committed(partitions: Set[TopicPartition]): F[Map[TopicPartition, OffsetAndMetadata]] =
      underlying.committed(partitions)
    override def committed(
        partitions: Set[TopicPartition],
        timeout: FiniteDuration
    ): F[Map[TopicPartition, OffsetAndMetadata]] =
      underlying.committed(partitions, timeout)
    override def seek(partition: TopicPartition, offset: Long): F[Unit] = underlying.seek(partition, offset)
    override def seekToBeginning[G[_]: Foldable](partitions: G[TopicPartition]): F[Unit] =
      underlying.seekToBeginning(partitions)
    override def seekToEnd[G[_]: Foldable](partitions: G[TopicPartition]): F[Unit] =
      underlying.seekToEnd(partitions)
    override def position(partition: TopicPartition): F[Long] = underlying.position(partition)
    override def position(partition: TopicPartition, timeout: FiniteDuration): F[Long] =
      underlying.position(partition, timeout)

    override def subscribe[G[_]: Reducible](topics: G[String]): F[Unit] = underlying.subscribe(topics)
    override def subscribe(regex: Regex): F[Unit] = underlying.subscribe(regex)
    override def unsubscribe: F[Unit] = underlying.unsubscribe
    override def groupMetadata: F[ConsumerGroupMetadata] = underlying.groupMetadata

    override def partitionsFor(topic: String): F[List[PartitionInfo]] = underlying.partitionsFor(topic)
    override def partitionsFor(topic: String, timeout: FiniteDuration): F[List[PartitionInfo]] =
      underlying.partitionsFor(topic, timeout)
    override def beginningOffsets(partitions: Set[TopicPartition]): F[Map[TopicPartition, Long]] =
      underlying.beginningOffsets(partitions)
    override def beginningOffsets(
        partitions: Set[TopicPartition],
        timeout: FiniteDuration
    ): F[Map[TopicPartition, Long]] =
      underlying.beginningOffsets(partitions, timeout)
    override def endOffsets(partitions: Set[TopicPartition]): F[Map[TopicPartition, Long]] =
      underlying.endOffsets(partitions)
    override def endOffsets(
        partitions: Set[TopicPartition],
        timeout: FiniteDuration
    ): F[Map[TopicPartition, Long]] =
      underlying.endOffsets(partitions, timeout)
    override def listTopics: F[Map[String, List[PartitionInfo]]] = underlying.listTopics
    override def listTopics(timeout: FiniteDuration): F[Map[String, List[PartitionInfo]]] =
      underlying.listTopics(timeout)
    override def offsetsForTimes(
        timestampsToSearch: Map[TopicPartition, Long]
    ): F[Map[TopicPartition, Option[OffsetAndTimestamp]]] =
      underlying.offsetsForTimes(timestampsToSearch)
    override def offsetsForTimes(
        timestampsToSearch: Map[TopicPartition, Long],
        timeout: FiniteDuration
    ): F[Map[TopicPartition, Option[OffsetAndTimestamp]]] =
      underlying.offsetsForTimes(timestampsToSearch, timeout)

    override def toString: String =
      s"MeteredKafkaConsumer($underlying)"

  }

}
