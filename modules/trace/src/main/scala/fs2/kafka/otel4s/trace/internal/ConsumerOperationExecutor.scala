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
private[otel4s] final class ConsumerOperationExecutor[F[_]: Temporal](
    metadata: ConsumerMetadata.Provider[F],
    tracing: Option[ConsumerTracing[F]],
    observation: KafkaObservation[F]
) { self =>
  private val runner = new KafkaOperationRunner[F](observation)

  // Signal policy is fixed for this handle. Select execution once, before processing records.
  private trait Execution {
    def run[A](dimensions: Option[String] => KafkaOperationMetadata)(
        prepare: (ConsumerTracing[F], ConsumerMetadata) => F[Option[OperationObserver[F, A]]]
    )(fa: F[A]): F[A]
  }

  private val passthrough = new Execution {
    def run[A](dimensions: Option[String] => KafkaOperationMetadata)(
        prepare: (ConsumerTracing[F], ConsumerMetadata) => F[Option[OperationObserver[F, A]]]
    )(fa: F[A]): F[A] = fa
  }

  private def execution(operation: KafkaOperation): Execution =
    tracing match {
      case Some(value) =>
        new Execution {
          def run[A](dimensions: Option[String] => KafkaOperationMetadata)(
              prepare: (ConsumerTracing[F], ConsumerMetadata) => F[Option[OperationObserver[F, A]]]
          )(fa: F[A]): F[A] =
            metadata.get.flatMap { resolved =>
              runner.run(operation, dimensions(resolved.groupId), prepare(value, resolved))(fa)
            }
        }
      case None if observation.durationEnabled(operation) =>
        new Execution {
          def run[A](dimensions: Option[String] => KafkaOperationMetadata)(
              prepare: (ConsumerTracing[F], ConsumerMetadata) => F[Option[OperationObserver[F, A]]]
          )(fa: F[A]): F[A] =
            metadata.get.flatMap { resolved =>
              runner.run(
                operation,
                dimensions(resolved.groupId),
                Temporal[F].pure(Option.empty[OperationObserver[F, A]])
              )(fa)
            }
        }
      case None => passthrough
    }

  private val processing = execution(KafkaOperation.Process)
  private val committing = execution(KafkaOperation.Commit)

  private trait Receive {
    def apply[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  }

  private val receiving: Receive = tracing match {
    case Some(value) =>
      new Receive {
        def apply[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          metadata.get.flatMap { resolved =>
            runner.delivered(records, resolved.groupId) *>
              runner.run(
                KafkaOperation.Receive,
                KafkaRecordMetadata.consumer(records, resolved.groupId),
                value.receive[K, V, A](records, resolved)
              )(fa)
          }
      }
    case None if observation.deliveryEnabled =>
      new Receive {
        def apply[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          metadata.get.flatMap { resolved =>
            runner.delivered(records, resolved.groupId) *>
              runner.run(
                KafkaOperation.Receive,
                KafkaRecordMetadata.consumer(records, resolved.groupId),
                Temporal[F].pure(Option.empty[OperationObserver[F, A]])
              )(fa)
          }
      }
    case None =>
      new Receive {
        def apply[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = fa
      }
  }

  final def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
    processing.run(KafkaRecordMetadata.consumer(Chunk.singleton(record), _))((value, resolved) =>
      value.process[K, V, A](record, resolved)
    )(fa)

  final def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa
    else
      processing.run(KafkaRecordMetadata.consumer(records, _))((value, resolved) =>
        value.processBatch[K, V, A](records, resolved)
      )(fa)

  final def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa else receiving(records)(fa)

  final def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
    if (offsets.isEmpty) fa
    else
      committing.run(KafkaRecordMetadata.offsets(offsets, _))((value, resolved) =>
        value.commitOffsets[A](offsets, resolved)
      )(fa)

  final def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
    if (records.isEmpty) fa
    else
      committing.run(KafkaRecordMetadata.consumer(records, _))((value, resolved) =>
        value.commit[K, V, A](records, resolved)
      )(fa)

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
