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
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.{ConsumerMetadata, KafkaMessageKey}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

/** Shared consumer execution for tracing and combined telemetry facades. Empty inputs bypass metadata resolution;
  * without tracing, metadata is resolved only when the operation has an enabled metric. Delivery counting precedes
  * receive execution and remains independent of span creation.
  */
private[otel4s] sealed abstract class ConsumerOperationExecutor[F[_]] { self =>
  def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]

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

private[otel4s] object ConsumerOperationExecutor {
  def create[F[_]: Temporal](
      metadata: ConsumerMetadata.Provider[F],
      tracing: Option[ConsumerTracing[F]],
      metrics: Option[KafkaObservation[F]]
  ): ConsumerOperationExecutor[F] =
    (tracing, metrics) match {
      case (Some(t), Some(m)) => new TracingAndMetrics(metadata, t, m)
      case (Some(t), None)    => new TracingOnly(metadata, t)
      case (None, Some(m))    => new MetricsOnly(metadata, m)
      case (None, None)       => new Passthrough[F]
    }

  private abstract class Tracing[F[_]: Temporal](
      metadata: ConsumerMetadata.Provider[F],
      tracing: ConsumerTracing[F]
  ) extends ConsumerOperationExecutor[F] {
    protected def run[A](
        operation: KafkaOperation,
        dimensions: => KafkaOperationMetadata,
        prepare: F[Option[OperationObserver[F, A]]]
    )(fa: F[A]): F[A]

    protected def countDelivery[K, V, A](records: Chunk[ConsumerRecord[K, V]], group: Option[String])(fa: F[A]): F[A]

    private def execute[A](operation: KafkaOperation, dimensions: Option[String] => KafkaOperationMetadata)(
        prepare: ConsumerMetadata => F[Option[OperationObserver[F, A]]]
    )(fa: F[A]): F[A] =
      metadata.get.flatMap { resolved =>
        run(operation, dimensions(resolved.groupId), prepare(resolved))(fa)
      }

    final def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
      execute(KafkaOperation.Process, KafkaRecordMetadata.consumer(Chunk.singleton(record), _))(
        tracing.process[K, V, A](record, _)
      )(fa)

    final def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      if (records.isEmpty) fa
      else
        execute(KafkaOperation.Process, KafkaRecordMetadata.consumer(records, _))(
          tracing.processBatch[K, V, A](records, _)
        )(fa)

    final def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      if (records.isEmpty) fa
      else
        metadata.get.flatMap { resolved =>
          val trace = tracing.receive[K, V, A](records, resolved)
          countDelivery(records, resolved.groupId)(
            run(KafkaOperation.Receive, KafkaRecordMetadata.consumer(records, resolved.groupId), trace)(fa)
          )
        }

    final def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      if (records.isEmpty) fa
      else
        execute(KafkaOperation.Commit, KafkaRecordMetadata.consumer(records, _))(
          tracing.commit[K, V, A](records, _)
        )(fa)

    final def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
      if (offsets.isEmpty) fa
      else
        execute(KafkaOperation.Commit, KafkaRecordMetadata.offsets(offsets, _))(tracing.commitOffsets[A](offsets, _))(
          fa
        )
  }

  private final class TracingAndMetrics[F[_]: Temporal](
      metadata: ConsumerMetadata.Provider[F],
      tracing: ConsumerTracing[F],
      metrics: KafkaObservation[F]
  ) extends Tracing[F](metadata, tracing) {
    private val runner = new KafkaOperationRunner[F](metrics)

    protected def run[A](
        operation: KafkaOperation,
        dimensions: => KafkaOperationMetadata,
        prepare: F[Option[OperationObserver[F, A]]]
    )(fa: F[A]): F[A] = runner.run(operation, dimensions, prepare)(fa)

    protected def countDelivery[K, V, A](records: Chunk[ConsumerRecord[K, V]], group: Option[String])(fa: F[A]): F[A] =
      runner.delivered(records, group) *> fa
  }

  private final class TracingOnly[F[_]: Temporal](
      metadata: ConsumerMetadata.Provider[F],
      tracing: ConsumerTracing[F]
  ) extends Tracing[F](metadata, tracing) {
    protected def run[A](
        operation: KafkaOperation,
        dimensions: => KafkaOperationMetadata,
        prepare: F[Option[OperationObserver[F, A]]]
    )(fa: F[A]): F[A] =
      prepare.flatMap {
        case Some(observer) => OperationLifecycle.run(observer)(fa)
        case None           => fa
      }

    protected def countDelivery[K, V, A](records: Chunk[ConsumerRecord[K, V]], group: Option[String])(fa: F[A]): F[A] =
      fa
  }

  private final class MetricsOnly[F[_]: Temporal](
      metadata: ConsumerMetadata.Provider[F],
      metrics: KafkaObservation[F]
  ) extends ConsumerOperationExecutor[F] {
    private val runner = new KafkaOperationRunner[F](metrics)

    private def run[A](operation: KafkaOperation, dimensions: Option[String] => KafkaOperationMetadata)(
        fa: F[A]
    ): F[A] =
      if (!metrics.durationEnabled(operation)) fa
      else
        metadata.get.flatMap { resolved =>
          runner.run(operation, dimensions(resolved.groupId), Temporal[F].pure(Option.empty[OperationObserver[F, A]]))(
            fa
          )
        }

    def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
      run(KafkaOperation.Process, KafkaRecordMetadata.consumer(Chunk.singleton(record), _))(fa)

    def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      if (records.isEmpty) fa else run(KafkaOperation.Process, KafkaRecordMetadata.consumer(records, _))(fa)

    def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      if (records.isEmpty || !metrics.deliveryEnabled) fa
      else metadata.get.flatMap(resolved => runner.delivered(records, resolved.groupId) *> fa)

    def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
      if (records.isEmpty) fa else run(KafkaOperation.Commit, KafkaRecordMetadata.consumer(records, _))(fa)

    def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
      if (offsets.isEmpty) fa else run(KafkaOperation.Commit, KafkaRecordMetadata.offsets(offsets, _))(fa)
  }

  private final class Passthrough[F[_]] extends ConsumerOperationExecutor[F] {
    def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = fa
    def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
    def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
    def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
    def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] = fa
  }
}
