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

import fs2.Chunk
import fs2.kafka.{ConsumerRecord, ProducerRecords, ProducerResult}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata

private[otel4s] object KafkaRecordMetadata {
  def consumer[K, V](records: Chunk[ConsumerRecord[K, V]], group: Option[String]): KafkaOperationMetadata =
    KafkaOperationMetadata(
      records.iterator.map(r => KafkaDestination(r.topic, Some(r.partition.toString))).toSet,
      group
    )

  def producer[K, V](records: ProducerRecords[K, V]): KafkaOperationMetadata =
    KafkaOperationMetadata(
      records.iterator.map(r => KafkaDestination(r.topic, r.partition.filter(_ >= 0).map(_.toString))).toSet
    )

  def submissions[K, V](records: ProducerRecords[K, V]): Map[KafkaDestination, Long] =
    records.iterator
      .map(r => KafkaDestination(r.topic, r.partition.filter(_ >= 0).map(_.toString)))
      .toVector
      .groupMapReduce(identity)(_ => 1L)(_ + _)

  def producerResult[K, V](records: ProducerRecords[K, V], result: ProducerResult[K, V]): KafkaOperationMetadata =
    if (result.isEmpty) producer(records)
    else
      KafkaOperationMetadata(result.iterator.map { case (_, metadata) =>
        KafkaDestination(metadata.topic(), Option.when(metadata.partition() >= 0)(metadata.partition().toString))
      }.toSet)

  def offsets(values: Map[TopicPartition, OffsetAndMetadata], group: Option[String]): KafkaOperationMetadata =
    KafkaOperationMetadata(
      values.keysIterator.map(p => KafkaDestination(p.topic(), Some(p.partition().toString))).toSet,
      group
    )

  def deliveries[K, V](records: Chunk[ConsumerRecord[K, V]]): Map[KafkaDestination, Long] =
    records.iterator
      .map(r => KafkaDestination(r.topic, Some(r.partition.toString)))
      .toVector
      .groupMapReduce(identity)(_ => 1L)(_ + _)
}
