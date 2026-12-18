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

import cats.effect.{Concurrent, Temporal}
import cats.syntax.functor._
import fs2.{Chunk, Pipe, Stream}
import fs2.kafka.{CommittableConsumerRecord, CommittableOffset, ConsumerRecord, KafkaConsumer, KafkaProducer}
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.otel4s.trace.KafkaMessageKey
import fs2.kafka.otel4s.internal.KafkaCommitBatching
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.metrics.MeterProvider

import scala.concurrent.duration.FiniteDuration

/** Binds telemetry to raw consumer streams. */
trait KafkaConsumerStreamTelemetrySyntax {
  implicit final class KafkaConsumerStreamTelemetryOps[F[_], K, V](
      private val self: Stream[F, KafkaConsumer[F, K, V]]
  ) {

    /** Binds the supplied factory to each consumer. */
    def instrumented(factory: KafkaTelemetry[F])(implicit
        ev: KafkaMessageKey[K]
    ): Stream[F, InstrumentedKafkaConsumer[F, K, V]] =
      self.map(factory.consumer(_))

    /** Creates one factory per stream evaluation, then binds it to each consumer. */
    def instrumented(config: KafkaTelemetry.Config[F])(implicit
        ev: KafkaMessageKey[K],
        F: Temporal[F],
        TP: TracerProvider[F],
        MP: MeterProvider[F],
        CM: ContextManager[F]
    ): Stream[F, InstrumentedKafkaConsumer[F, K, V]] =
      Stream.eval(KafkaTelemetry.create[F](config)).flatMap(factory => self.map(factory.consumer(_)))
  }
}

/** Runs managed operations on streams of bound consumers. The handle's configured signals determine telemetry. */
trait InstrumentedKafkaConsumerStreamTelemetrySyntax {
  implicit final class InstrumentedKafkaConsumerStreamTelemetryOps[F[_], K, V](
      private val self: Stream[F, InstrumentedKafkaConsumer[F, K, V]]
  ) {

    /** Counts delivery, processes each chunk, and commits after successful processing. */
    def consumeChunkInstrumented(f: Chunk[ConsumerRecord[K, V]] => F[CommitNow])(implicit
        F: Concurrent[F]
    ): F[Nothing] =
      self.evalMap(_.consumeChunk(f)).compile.onlyOrError

    /** Counts delivery, processes records individually, and commits after successful processing of the chunk. */
    def consumeRecordInstrumented[A](f: ConsumerRecord[K, V] => F[A])(implicit F: Concurrent[F]): F[Nothing] =
      self.evalMap(_.consumeRecord(f)).compile.onlyOrError

    /** Counts delivery and observes per-record processing, emitting callback results without committing offsets. */
    def recordsInstrumented[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A] =
      self.flatMap(_.records(f))
  }
}

/** Binds telemetry to raw producer streams. */
trait KafkaProducerStreamTelemetrySyntax {
  implicit final class KafkaProducerStreamTelemetryOps[F[_], K, V](
      private val self: Stream[F, KafkaProducer.WithSettings[F, K, V]]
  ) {

    /** Binds the supplied factory to each producer. */
    def instrumented(factory: KafkaTelemetry[F])(implicit
        ev: KafkaMessageKey[K]
    ): Stream[F, InstrumentedKafkaProducer[F, K, V]] =
      self.map(factory.producer(_))

    /** Creates one factory per stream evaluation, then binds it to each producer. */
    def instrumented(config: KafkaTelemetry.Config[F])(implicit
        ev: KafkaMessageKey[K],
        F: Temporal[F],
        TP: TracerProvider[F],
        MP: MeterProvider[F],
        CM: ContextManager[F]
    ): Stream[F, InstrumentedKafkaProducer[F, K, V]] =
      Stream.eval(KafkaTelemetry.create[F](config)).flatMap(factory => self.map(factory.producer(_)))
  }
}

/** Binds telemetry to a raw producer. */
trait KafkaProducerTelemetrySyntax {
  implicit final class KafkaProducerTelemetryOps[F[_], K, V](private val self: KafkaProducer.WithSettings[F, K, V]) {

    /** Binds the supplied factory to this producer. */
    def instrumented(factory: KafkaTelemetry[F])(implicit ev: KafkaMessageKey[K]): InstrumentedKafkaProducer[F, K, V] =
      factory.producer(self)

    /** Creates a factory and binds it to this producer. Reuse an existing factory to share instruments across clients.
      */
    def instrumented(config: KafkaTelemetry.Config[F])(implicit
        ev: KafkaMessageKey[K],
        F: Temporal[F],
        TP: TracerProvider[F],
        MP: MeterProvider[F],
        CM: ContextManager[F]
    ): F[InstrumentedKafkaProducer[F, K, V]] =
      KafkaTelemetry.create[F](config).map(_.producer(self))
  }
}

/** Batches offset commits through a combined telemetry operation handle. */
trait ConsumerTelemetrySyntax {
  implicit final class ConsumerTelemetryOps[F[_]](private val telemetry: ConsumerTelemetry[F]) {

    /** Batches offsets until `n` offsets arrive or `d` elapses, observing each original committer's commit call through
      * the shared tracing and metrics lifecycle. Batch waiting has no telemetry. Use offsets from the consumer
      * described by this handle's metadata. Disabled signals still commit normally; empty input emits nothing. Commit
      * spans are roots and record counts remain unknown; commits do not count delivery.
      */
    def commitBatchWithin(n: Int, d: FiniteDuration)(implicit F: Temporal[F]): Pipe[F, CommittableOffset[F], Unit] =
      KafkaCommitBatching.within(n, d)((offsets, commit) => telemetry.commitOffsets(offsets)(commit))
  }
}

/** Syntax for binding raw clients and consuming streams with explicitly named instrumentation methods. */
object syntax
    extends KafkaConsumerStreamTelemetrySyntax
    with InstrumentedKafkaConsumerStreamTelemetrySyntax
    with KafkaProducerStreamTelemetrySyntax
    with KafkaProducerTelemetrySyntax
    with ConsumerTelemetrySyntax
