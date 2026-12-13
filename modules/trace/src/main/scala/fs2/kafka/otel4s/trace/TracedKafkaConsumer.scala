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

package fs2.kafka.otel4s.trace

import cats.effect.{Clock, Concurrent}
import org.typelevel.otel4s.context.ContextManager
import fs2.kafka.otel4s.internal.{KafkaObservation, KafkaConsumerClient, KafkaConsumerOperations}
import cats.syntax.all._
import fs2.{Chunk, Stream}
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.{CommittableConsumerRecord, ConsumerRecord, KafkaConsumer}
import org.typelevel.otel4s.trace.Tracer

/** A consumer-bound tracing handle for `fs2-kafka`.
  *
  * Unlike producer tracing, consumer tracing cannot be a fully transparent drop-in replacement, because the important
  * `process` boundary lives in user code. This handle keeps the association with a specific [[fs2.kafka.KafkaConsumer]]
  * while still making consumer tracing explicit.
  */
trait TracedKafkaConsumer[F[_], K, V] {

  /** The underlying Kafka consumer this tracing handle is bound to.
    */
  def underlying: KafkaConsumer[F, K, V]

  /** Configured process and receive operations bound to this consumer's cached metadata. */
  def spans: ConsumerSpans[F]

  /** Consume from all assigned partitions concurrently, tracing each emitted chunk.
    *
    * Each emitted committable chunk is wrapped in a chunk-level `receive` span via
    * [[ConsumerSpans.receiveCommittable]], then in one batch `process` span while the supplied `chunkProcessor` runs.
    * The callback receives the plain [[ConsumerRecord]] values for that chunk and runs once. Offsets from the
    * corresponding committable records are collected and committed after the callback effect completes successfully,
    * outside the receive span and inside a `commit` span.
    *
    * Configure [[KafkaTracer.Config.withoutReceiveSpans]], [[KafkaTracer.Config.withoutProcessSpans]], or
    * [[KafkaTracer.Config.withoutCommitSpans]] to suppress individual spans without changing consumption or commit
    * behavior.
    *
    * Execution scope for one chunk, with all spans enabled and no ambient application span:
    * {{{
    * Input chunk: [m1, m2, m3]
    *
    *                          time -->
    *                     +--------+--------------------------+--------+
    * work                |deliver | handleChunk([m1,m2,m3])   |commit  |
    *                     | chunk  |       called once        |offsets |
    *                     +--------+--------------------------+--------+
    *
    * Span lifetime                                                         Controlled by
    * --------------------------------------------------------------------  ----------------------------
    * receive             [=======]                                         withReceiveSpanSetup
    * process batch                [=========================]              withBatchProcessSpanSetup
    * commit                                                  [=======]     withCommitSpanSetup
    * }}}
    *
    * With the default process relationship, receive ends before processing; receive and process spans are independent
    * roots. Bars show timing; widths are illustrative. Returning `None` from a setup function removes only its span
    * row; handler execution and commit behavior are unchanged. Indentation is reserved for actual parent-child span
    * relationships.
    *
    * By default, process and receive spans are roots linked to incoming message contexts.
    * [[KafkaTracer.Config.SpanSetup.Process.relationship]] can parent single-record and singleton batch process spans
    * from message context. Failure or cancellation of the callback skips the owned commit. Selecting the latest record
    * per key inside the callback still commits the original chunk's offsets after success. Explicit `spans.process`
    * calls add spans only around selected work, controlled by [[KafkaTracer.Config.withProcessSpanSetup]].
    *
    * To keep only those explicit per-record process spans, configure `withBatchProcessSpanSetup(_ => None)`.
    *
    * To create app child spans for each message you actually process, use the current batch process span as parent:
    * {{{
    * tracedConsumer.consumeChunkTraced { chunk =>
    *   chunk.traverse_ { record =>
    *     Tracer[IO].span("handle order").surround(handle(record))
    *   }.as(CommitNow)
    * }
    * }}}
    * With all spans enabled and no ambient app span, the parentage is:
    * {{{
    * > receive
    * > process batch
    *   > handle order (m1)
    *   > handle order (m2)
    *   > handle order (m3)
    * > commit
    * }}}
    */
  def consumeChunkTraced(chunkProcessor: Chunk[ConsumerRecord[K, V]] => F[CommitNow]): F[Nothing]

  /** Consume from all assigned partitions concurrently, tracing each emitted chunk.
    *
    * Each emitted committable chunk is split into offsets and plain [[ConsumerRecord]] values. The supplied
    * `recordProcessor` is evaluated once per record inside `process`, so each record gets its own `process` span using
    * trace context extracted from that record's headers when available. Delivery gets a short `receive` span before
    * handlers run, and offsets from the corresponding committable records are collected and committed after all records
    * have been processed successfully inside a `commit` span.
    *
    * Configure [[KafkaTracer.Config.withoutReceiveSpans]], [[KafkaTracer.Config.withoutProcessSpans]], or
    * [[KafkaTracer.Config.withoutCommitSpans]] to suppress individual spans without changing consumption or commit
    * behavior.
    *
    * Execution scope for one chunk, with all spans enabled and no ambient application span:
    * {{{
    * Input chunk: [m1, m2, m3]
    *
    *                          time -->
    *                     +--------+--------+--------+--------+--------+
    * work                |deliver |handle  |handle  |handle  |commit  |
    *                     | chunk  |  m1    |  m2    |  m3    |offsets |
    *                     +--------+--------+--------+--------+--------+
    *
    * Span lifetime                                                         Controlled by
    * --------------------------------------------------------------------  ----------------------------
    * receive             [=======]                                         withReceiveSpanSetup
    * process (m1)                 [=======]                                withProcessSpanSetup
    * process (m2)                          [=======]                       withProcessSpanSetup
    * process (m3)                                   [=======]              withProcessSpanSetup
    * commit                                                  [=======]     withCommitSpanSetup
    * }}}
    *
    * With the default process relationship, receive ends before processing; receive and process spans are independent
    * roots. Bars show timing; widths are illustrative. Returning `None` from a setup function removes only its span
    * row; handler execution and commit behavior are unchanged. Indentation is reserved for actual parent-child span
    * relationships.
    *
    * By default, process and receive spans are roots linked to incoming message contexts.
    * [[KafkaTracer.Config.SpanSetup.Process.relationship]] can parent single-record and singleton batch process spans
    * from message context. Failure or cancellation of a handler skips the owned commit.
    */
  def consumeRecordTraced[A](recordProcessor: ConsumerRecord[K, V] => F[A]): F[Nothing]

  /** Convenience stream for the common traced-consumption shape: a chunk-level `receive` span around delivery, plus a
    * per-record `process` span for each record in that chunk.
    *
    * This is shorthand for consuming the underlying partitioned stream chunk-by-chunk, wrapping each chunk with
    * [[ConsumerSpans.receiveCommittable]], and then wrapping each record callback with `process`.
    *
    * Is shorthand for:
    *
    * {{{
    * tracedConsumer.underlying.partitionedStream
    *   .map(
    *     _.chunks.flatMap { chunk =>
    *       Stream
    *         .eval(tracedConsumer.spans.receiveCommittable(chunk)(Concurrent[F].pure(chunk)))
    *         .flatMap(records =>
    *           Stream.chunk(records).evalMap(record => tracedConsumer.spans.process(record)(f(record)))
    *         )
    *     }
    *   )
    *   .parJoinUnbounded
    * }}}
    *
    * This method does not commit offsets or emit `commit` spans. Use it with
    * `tracedConsumer.spans.commitBatchWithin(n, d)` to trace downstream offset commits. That helper reports the topics
    * and partitions available from offsets, while record counts and record details remain unknown. The standard
    * `fs2.kafka.commitBatchWithin` pipe also works, but does not add tracing. Commit spans are always roots,
    * independent of the active span when each commit call runs.
    *
    * Execution scope for one chunk, with all spans enabled and no ambient application span:
    * {{{
    * Input chunk: [m1, m2, m3]
    *
    *                          time -->
    *                     +--------+--------+--------+--------+
    * work                |deliver |handle  |handle  |handle  |
    *                     | chunk  |  m1    |  m2    |  m3    |
    *                     +--------+--------+--------+--------+
    *
    * Span lifetime                                             Controlled by
    * --------------------------------------------------------  -------------------------
    * > receive           [=======]                             withReceiveSpanSetup
    * > process (m1)               [=======]                    withProcessSpanSetup
    * > process (m2)                        [=======]           withProcessSpanSetup
    * > process (m3)                                 [=======]  withProcessSpanSetup
    *
    * Results are emitted after each handler; no automatic commit.
    * }}}
    *
    * With the default process relationship, receive ends before processing; receive and process spans are independent
    * roots. Bars show timing; widths are illustrative. Returning `None` from a setup function removes only its span
    * row; handler execution and commit behavior are unchanged. Indentation is reserved for actual parent-child span
    * relationships.
    *
    * By default, process and receive spans are roots linked to incoming message contexts.
    * [[KafkaTracer.Config.SpanSetup.Process.relationship]] can parent single-record and singleton batch process spans
    * from message context. A downstream standard fs2-kafka commit pipe commits offsets without adding tracing on its
    * own.
    */
  def recordsTraced[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A]

}

object TracedKafkaConsumer {

  /** Creates a no-op traced consumer bound to `underlying`.
    *
    * Consumer operations are delegated without emitting spans or extracting trace context.
    */
  def noop[F[_]: Concurrent, K, V](
      underlying: KafkaConsumer[F, K, V]
  ): TracedKafkaConsumer[F, K, V] =
    new Noop[F, K, V](underlying)

  final private[otel4s] class Impl[F[_]: Concurrent: Clock: Tracer: ContextManager, K: KafkaMessageKey, V](
      override val underlying: KafkaConsumer[F, K, V],
      config: KafkaTracer.Config,
      observation: KafkaObservation[F]
  ) extends TracedKafkaConsumer[F, K, V] {

    private val spanCore =
      ConsumerSpans[F](
        ConsumerMetadata.Provider.fromConsumer(underlying),
        config,
        observation
      )

    override val spans: ConsumerSpans[F] = spanCore

    private val operations = new KafkaConsumerOperations[F, K, V] {
      def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = spans.process(record)(fa)
      def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = spans.processBatch(records)(fa)
      def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = spans.receive(records)(fa)
      def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = spanCore.commit(records)(fa)
      def commitOffsets[A](
          offsets: Map[org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata]
      )(fa: F[A]): F[A] = spans.commitOffsets(offsets)(fa)
    }
    private val client = new KafkaConsumerClient[F, K, V](underlying, operations)

    override def consumeChunkTraced(f: Chunk[ConsumerRecord[K, V]] => F[CommitNow]): F[Nothing] = client.consumeChunk(f)
    override def consumeRecordTraced[A](f: ConsumerRecord[K, V] => F[A]): F[Nothing] = client.consumeRecord(f)
    override def recordsTraced[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A] = client.records(f)

  }

  final private class Noop[F[_]: Concurrent, K, V](
      override val underlying: KafkaConsumer[F, K, V]
  ) extends TracedKafkaConsumer[F, K, V] {

    override val spans: ConsumerSpans[F] = ConsumerSpans.noop[F]

    override def consumeChunkTraced(chunkProcessor: Chunk[ConsumerRecord[K, V]] => F[CommitNow]): F[Nothing] =
      underlying.consumeChunk(chunkProcessor)

    override def consumeRecordTraced[A](recordProcessor: ConsumerRecord[K, V] => F[A]): F[Nothing] =
      underlying.consumeChunk(records => records.traverseVoid(recordProcessor).as(CommitNow))

    override def recordsTraced[A](f: CommittableConsumerRecord[F, K, V] => F[A]): Stream[F, A] =
      underlying.partitionedStream
        .map(_.evalMap(f))
        .parJoinUnbounded

  }

}
