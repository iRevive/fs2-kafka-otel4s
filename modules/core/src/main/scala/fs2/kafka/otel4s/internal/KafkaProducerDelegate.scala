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

import cats.effect.Resource
import fs2.kafka._
import org.apache.kafka.clients.consumer.{ConsumerGroupMetadata, OffsetAndMetadata}
import org.apache.kafka.common.{Metric, MetricName, PartitionInfo, TopicPartition}

/** Forwards the upstream producer interface. Instrumented bindings override send and transaction orchestration;
  * serializer rebinding remains specific to each binding's return type and key-rendering requirements.
  */
private[otel4s] abstract class KafkaProducerDelegate[F[_], K, V](
    delegate: KafkaProducer.WithSettings[F, K, V]
) extends KafkaProducer.WithSettings[F, K, V] {
  def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] = delegate.produce(records)
  def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
    delegate.produceTransactionally(records)
  def produceAndCommitTransactionally(records: TransactionalProducerRecords[F, K, V]): F[ProducerResult[K, V]] =
    delegate.produceAndCommitTransactionally(records)
  def initTransactions: F[Unit] = delegate.initTransactions
  def transaction: Resource[F, Unit] = delegate.transaction
  def sendOffsetsToTransaction(
      offsets: Map[TopicPartition, OffsetAndMetadata],
      group: ConsumerGroupMetadata
  ): F[Unit] = delegate.sendOffsetsToTransaction(offsets, group)
  def metrics: F[Map[MetricName, Metric]] = delegate.metrics
  def partitionsFor(topic: String): F[List[PartitionInfo]] = delegate.partitionsFor(topic)
  def settings: ProducerSettings[F, K, V] = delegate.settings
}
