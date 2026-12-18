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

import cats.effect.{Concurrent, Temporal}
import cats.syntax.functor._
import fs2.{Chunk, Pipe, Stream}
import fs2.kafka.{CommittableConsumerRecord, CommittableOffset, ConsumerRecord, KafkaConsumer, KafkaProducer}
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.InstrumentedKafkaConsumer
import fs2.kafka.otel4s.internal.KafkaCommitBatching
import org.typelevel.otel4s.metrics.MeterProvider

import scala.concurrent.duration.FiniteDuration

/** Binds metrics to raw consumer streams. */
trait KafkaConsumerStreamMetricsSyntax {
  implicit final class KafkaConsumerStreamMetricsOps[F[_], K, V](
      private val self: Stream[F, KafkaConsumer[F, K, V]]
  ) {

    /** Binds the supplied factory to each consumer. */
    def withMetrics(factory: KafkaMetrics[F]): Stream[F, InstrumentedKafkaConsumer[F, K, V]] =
      self.map(factory.consumer(_))

    /** Creates one factory per stream evaluation, then binds it to each consumer. */
    def withMetrics(config: KafkaMetrics.Config[F])(implicit
        F: Temporal[F],
        MP: MeterProvider[F]
    ): Stream[F, InstrumentedKafkaConsumer[F, K, V]] =
      Stream.eval(KafkaMetrics.create[F](config)).flatMap(factory => self.map(factory.consumer(_)))
  }
}

/** Runs managed operations on streams of bound consumers. The handle's configured signals determine telemetry. */
trait InstrumentedKafkaConsumerStreamMetricsSyntax {
  implicit final class InstrumentedKafkaConsumerStreamMetricsOps[F[_], K, V](
      private val self: Stream[F, InstrumentedKafkaConsumer[F, K, V]]
  ) {

    /** Counts delivery, processes each chunk, and commits after successful processing. */
    def consumeChunkMetered(f: Chunk[ConsumerRecord[K, V]] => F[CommitNow])(implicit F: Concurrent[F]): F[Nothing] =
      self.evalMap(_.consumeChunk(f)).compile.onlyOrError

    /** Counts delivery, processes records individually, and commits after successful processing of the chunk. */
    def consumeRecordMetered[A](f: ConsumerRecord[K, V] => F[A])(implicit F: Concurrent[F]): F[Nothing] =
      self.evalMap(_.consumeRecord(f)).compile.onlyOrError

    /** Counts delivery and observes per-record processing, emitting callback results without committing offsets. */
    def recordsMetered[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A] =
      self.flatMap(_.records(f))
  }
}

/** Binds metrics to raw producer streams. */
trait KafkaProducerStreamMetricsSyntax {
  implicit final class KafkaProducerStreamMetricsOps[F[_], K, V](
      private val self: Stream[F, KafkaProducer.WithSettings[F, K, V]]
  ) {

    /** Binds the supplied factory to each producer. */
    def withMetrics(factory: KafkaMetrics[F]): Stream[F, KafkaProducer.WithSettings[F, K, V]] =
      self.map(factory.producer(_))

    /** Creates one factory per stream evaluation, then binds it to each producer. */
    def withMetrics(config: KafkaMetrics.Config[F])(implicit
        F: Temporal[F],
        MP: MeterProvider[F]
    ): Stream[F, KafkaProducer.WithSettings[F, K, V]] =
      Stream.eval(KafkaMetrics.create[F](config)).flatMap(factory => self.map(factory.producer(_)))
  }
}

/** Binds metrics to a raw producer. */
trait KafkaProducerMetricsSyntax {
  implicit final class KafkaProducerMetricsOps[F[_], K, V](private val self: KafkaProducer.WithSettings[F, K, V]) {

    /** Binds the supplied factory to this producer. */
    def withMetrics(factory: KafkaMetrics[F]): KafkaProducer.WithSettings[F, K, V] =
      factory.producer(self)

    /** Creates a factory and binds it to this producer. Reuse an existing factory to share instruments across clients.
      */
    def withMetrics(config: KafkaMetrics.Config[F])(implicit
        F: Temporal[F],
        MP: MeterProvider[F]
    ): F[KafkaProducer.WithSettings[F, K, V]] =
      KafkaMetrics.create[F](config).map(_.producer(self))
  }
}

/** Batches offset commits through a metrics operation handle. */
trait ConsumerMetricsSyntax {
  implicit final class ConsumerMetricsOps[F[_]](private val metrics: ConsumerMetrics[F]) {

    /** Batches offsets until `n` offsets arrive or `d` elapses, measuring each original committer's commit call. Batch
      * waiting is not measured. Use offsets from this handle's consumer group. Disabled commit metrics still commit
      * normally; empty input emits nothing. Commits do not count delivery or reveal a record count.
      */
    def commitBatchWithin(n: Int, d: FiniteDuration)(implicit F: Temporal[F]): Pipe[F, CommittableOffset[F], Unit] =
      KafkaCommitBatching.within(n, d)((offsets, commit) => metrics.commitOffsets(offsets)(commit))
  }
}

/** Syntax for binding raw clients and consuming streams with explicitly named instrumentation methods. */
object syntax
    extends KafkaConsumerStreamMetricsSyntax
    with InstrumentedKafkaConsumerStreamMetricsSyntax
    with KafkaProducerStreamMetricsSyntax
    with KafkaProducerMetricsSyntax
    with ConsumerMetricsSyntax
