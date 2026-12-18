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

import cats.effect.{Concurrent, Resource, Temporal}
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.internal.{
  KafkaObservation,
  KafkaOperationRunner,
  KafkaOperationMetadata,
  KafkaRecordMetadata,
  OperationObserver,
  KafkaConsumerOperations,
  KafkaProducerBinding,
  KafkaProducerClient,
  KafkaOperation
}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import fs2.kafka.otel4s.metrics.{ConsumerMetrics, KafkaMetrics, ProducerMetrics}
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.trace.internal.{ConsumerTracing, KafkaTracing}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

/** Configures both signals and binds one operation owner to each client. Standalone KafkaTracer and KafkaMetrics remain
  * independently usable. Providers and the implicit context manager must belong to the same telemetry instance for
  * scope propagation and exemplars. Disabled signals do not initialize their provider.
  */
sealed trait KafkaTelemetry[F[_]] {
  def producer[K: KafkaMessageKey, V](producer: KafkaProducer.WithSettings[F, K, V]): InstrumentedKafkaProducer[F, K, V]
  def consumer[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V]

  /** Tracing-only producer operations. Disabled tracing passes effects through without metadata lookup. */
  def producerSpans(metadata: ProducerMetadata.Provider[F]): ProducerSpans[F]

  /** Tracing-only consumer operations. Disabled tracing passes effects through without metadata lookup. */
  def consumerSpans(metadata: ConsumerMetadata.Provider[F]): ConsumerSpans[F]

  /** Metrics-only producer operations, without tracing or header propagation. */
  def producerMetrics: ProducerMetrics[F]

  /** Metrics-only consumer operations bound to the supplied group, without tracing metadata lookup. */
  def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F]

  /** Low-level producer operations using explicit tracing metadata and the shared signal lifecycle. */
  def producerTelemetry(metadata: ProducerMetadata.Provider[F]): ProducerTelemetry[F]

  /** Low-level consumer operations using metadata from the consumer that produced the records and offsets. */
  def consumerTelemetry(metadata: ConsumerMetadata.Provider[F]): ConsumerTelemetry[F]

}

object KafkaTelemetry {
  sealed trait Config {
    private[otel4s] def tracing: Option[KafkaTracer.Config]
    private[otel4s] def metrics: Option[KafkaMetrics.Config]
    private[otel4s] def server: Option[(String, Option[Int])]
    def withTracing(config: KafkaTracer.Config): Config
    def withoutTracing: Config
    def withMetrics(config: KafkaMetrics.Config): Config
    def withoutMetrics: Config

    /** Common logical broker endpoint. Applied to each enabled signal after its individual configuration. */
    def withServerAddress(address: String, port: Option[Int]): Config
  }
  object Config {
    val default: Config = Impl(Some(KafkaTracer.Config.default), Some(KafkaMetrics.Config.default), None)
    private final case class Impl(
        tracing: Option[KafkaTracer.Config],
        metrics: Option[KafkaMetrics.Config],
        server: Option[(String, Option[Int])]
    ) extends Config {
      def withTracing(config: KafkaTracer.Config): Config = copy(tracing = Some(config))
      def withoutTracing: Config = copy(tracing = None)
      def withMetrics(config: KafkaMetrics.Config): Config = copy(metrics = Some(config))
      def withoutMetrics: Config = copy(metrics = None)
      def withServerAddress(address: String, port: Option[Int]): Config = copy(server = Some(address -> port))
    }
  }

  /** The diagnostic sink should be bounded and independent of these instruments. Runtime metric recording failures are
    * reported once and contained; exporter, resource, sampler, and reader configuration stays with the backend.
    * Although disabled providers are not initialized, this combined factory requires both provider capabilities; use
    * the standalone factories when only one capability is available.
    */
  def create[F[_]: Temporal: TracerProvider: MeterProvider: ContextManager](
      config: Config,
      reportError: Throwable => F[Unit]
  ): F[KafkaTelemetry[F]] = {
    val tracing =
      config.tracing.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })
    val metrics =
      config.metrics.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })
    for {
      metricHandle <- metrics.traverse(c => KafkaMetrics.create[F](c, reportError))
      tracingHandle <- tracing.traverse(KafkaTracing.create[F])
    } yield new Impl(tracingHandle, metricHandle)
  }

  def resource[F[_]: Temporal: TracerProvider: MeterProvider: ContextManager](
      config: Config,
      reportError: Throwable => F[Unit]
  ): Resource[F, KafkaTelemetry[F]] = Resource.eval(create(config, reportError))

  private final class Impl[F[_]: Temporal](
      tracing: Option[KafkaTracing[F]],
      metrics: Option[KafkaMetrics[F]]
  ) extends KafkaTelemetry[F] {
    private val tracer = tracing.fold(KafkaTracer.noop[F])(KafkaTracer.fromTracing[F])
    private val observation = metrics.fold(KafkaObservation.noop[F])(_.observation)
    private val runner = new KafkaOperationRunner[F](observation)

    def producerSpans(metadata: ProducerMetadata.Provider[F]): ProducerSpans[F] = tracer.producerSpans(metadata)
    def consumerSpans(metadata: ConsumerMetadata.Provider[F]): ConsumerSpans[F] = tracer.consumerSpans(metadata)
    def producerMetrics: ProducerMetrics[F] =
      metrics
        .fold(ProducerMetrics.create[F](KafkaObservation.noop[F], (_, _, _) => Temporal[F].unit))(_.producerMetrics)
    def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F] =
      metrics.fold(ConsumerMetrics.create[F](KafkaObservation.noop[F], groupId))(_.consumerMetrics(groupId))

    def producer[K: KafkaMessageKey, V](
        producer: KafkaProducer.WithSettings[F, K, V]
    ): InstrumentedKafkaProducer[F, K, V] = {
      KafkaProducerClient.requireRaw(producer)
      val traced = tracing.fold(
        TracedKafkaProducer.noop(metrics.fold(producer)(_.producer(producer)))
      )(value => new TracedKafkaProducer.Impl(producer, value, observation))
      new InstrumentedKafkaProducer[F, K, V] with KafkaProducerBinding {
        val underlying: KafkaProducer.WithSettings[F, K, V] = producer
        val spans: ProducerSpans[F] = traced.spans
        def injectHeaders(record: ProducerRecord[K, V]): F[ProducerRecord[K, V]] = traced.injectHeaders(record)
        def injectHeaders(records: ProducerRecords[K, V]): F[ProducerRecords[K, V]] = traced.injectHeaders(records)
        def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] = traced.produce(records)
        def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
          traced.produceTransactionally(records)
        def produceAndCommitTransactionally(records: TransactionalProducerRecords[F, K, V]): F[ProducerResult[K, V]] =
          traced.produceAndCommitTransactionally(records)
        def initTransactions: F[Unit] = underlying.initTransactions
        def transaction: Resource[F, Unit] = underlying.transaction
        def sendOffsetsToTransaction(
            offsets: Map[TopicPartition, OffsetAndMetadata],
            group: org.apache.kafka.clients.consumer.ConsumerGroupMetadata
        ): F[Unit] = underlying.sendOffsetsToTransaction(offsets, group)
        def metrics: F[Map[org.apache.kafka.common.MetricName, org.apache.kafka.common.Metric]] = underlying.metrics
        def partitionsFor(topic: String): F[List[org.apache.kafka.common.PartitionInfo]] =
          underlying.partitionsFor(topic)
        def settings: ProducerSettings[F, K, V] = underlying.settings
        def withSerializers[K2, V2](
            key: KeySerializer[F, K2],
            value: ValueSerializer[F, V2]
        ): InstrumentedKafkaProducer[F, K2, V2] = {
          import KafkaMessageKey.Noop._
          Impl.this.producer(underlying.withSerializers(key, value))
        }
        def tracedWithSerializers[K2: KafkaMessageKey, V2](
            key: KeySerializer[F, K2],
            value: ValueSerializer[F, V2]
        ): InstrumentedKafkaProducer[F, K2, V2] =
          Impl.this.producer(underlying.withSerializers(key, value))
      }
    }
    def consumer[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V] = {
      val metadata =
        if (tracing.isDefined) ConsumerMetadata.Provider.fromConsumer(consumer)
        else ConsumerMetadata.Provider.constant[F](ConsumerMetadata(None, consumer.settings.properties.get("group.id")))
      InstrumentedKafkaConsumer.create(consumer, consumerTelemetry(metadata).bind[K, V])
    }

    def producerTelemetry(metadata: ProducerMetadata.Provider[F]): ProducerTelemetry[F] = {
      val prepared = tracing.map(_.producer(metadata))
      val measured = metrics.map(_.producerMetrics)
      new ProducerTelemetry[F] {
        def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
            send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
        ): F[F[ProducerResult[K, V]]] =
          prepared match {
            case Some(value) => runner.send(records, value.prepare(records))(send)
            case None        => measured.fold(send(records))(_.produce(records)(send))
          }
        def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
          measured.fold(Concurrent[F].unit)(_.recordSendAttempt(topic, partition, error))
      }
    }

    def consumerTelemetry(metadata: ConsumerMetadata.Provider[F]): ConsumerTelemetry[F] = {
      val prepared = tracing.map(_.consumer)
      new ConsumerTelemetry[F] {
        private def measured[A](operation: KafkaOperation)(fa: F[A])(run: ConsumerMetrics[F] => F[A]): F[A] =
          metrics
            .filter(_.observesConsumer(operation))
            .fold(fa)(value => metadata.get.flatMap(m => run(value.consumerMetrics(m.groupId))))

        private def run[A](operation: KafkaOperation, dimensions: Option[String] => KafkaOperationMetadata)(
            prepare: (ConsumerTracing[F], ConsumerMetadata) => F[Option[OperationObserver[F, A]]]
        )(fa: F[A])(measure: ConsumerMetrics[F] => F[A]): F[A] =
          prepared match {
            case Some(value) =>
              metadata.get.flatMap { resolved =>
                runner.run(operation, dimensions(resolved.groupId), prepare(value, resolved))(fa)
              }
            case None => measured(operation)(fa)(measure)
          }

        def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
          run(KafkaOperation.Process, KafkaRecordMetadata.consumer(Chunk.singleton(record), _))((value, resolved) =>
            value.process[K, V, A](record, resolved)
          )(fa)(_.process(record)(fa))
        def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          if (records.isEmpty) fa
          else
            run(KafkaOperation.Process, KafkaRecordMetadata.consumer(records, _))((value, resolved) =>
              value.processBatch[K, V, A](records, resolved)
            )(fa)(_.processBatch(records)(fa))
        def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          if (records.isEmpty) fa
          else
            prepared match {
              case Some(value) =>
                metadata.get.flatMap { resolved =>
                  val trace = value.receive[K, V, A](records, resolved)
                  runner.delivered(records, resolved.groupId) *>
                    runner.run(KafkaOperation.Receive, KafkaRecordMetadata.consumer(records, resolved.groupId), trace)(
                      fa
                    )
                }
              case None => measured(KafkaOperation.Receive)(fa)(_.receive(records)(fa))
            }
        def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
          if (offsets.isEmpty) fa
          else
            run(KafkaOperation.Commit, KafkaRecordMetadata.offsets(offsets, _))((value, resolved) =>
              value.commitOffsets[A](offsets, resolved)
            )(fa)(_.commitOffsets(offsets)(fa))
        private[otel4s] def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          if (records.isEmpty) fa
          else
            run(KafkaOperation.Commit, KafkaRecordMetadata.consumer(records, _))((value, resolved) =>
              value.commit[K, V, A](records, resolved)
            )(fa)(_.commit(records)(fa))
      }
    }

  }
}

/** A producer implementing the upstream interface with tracing and metrics sharing one operation owner. Send
  * spans/histograms finish at the first terminal await; abandoned awaits remain unfinished. Enabled sent counts record
  * successful outer submissions immediately; failed/canceled submissions omit unknown partial sends.
  */
sealed trait InstrumentedKafkaProducer[F[_], K, V] extends TracedKafkaProducer[F, K, V] {

  /** The raw client. Operations invoked directly on it bypass this handle's instrumentation. */
  def underlying: KafkaProducer.WithSettings[F, K, V]

  /** Changes serializers while retaining both signals, but omits derived `kafka.message.key` attributes for the new key
    * type. Use [[tracedWithSerializers]] to supply key-rendering evidence.
    */
  @deprecated(
    "Use tracedWithSerializers instead. withSerializers keeps tracing and metrics but drops KafkaMessageKey-based key extraction for the new key type.",
    since = "0.4.0"
  )
  override def withSerializers[K2, V2](
      key: KeySerializer[F, K2],
      value: ValueSerializer[F, V2]
  ): InstrumentedKafkaProducer[F, K2, V2]

  /** Changes serializers while retaining both signals and deriving key attributes with the new key type's evidence. */
  override def tracedWithSerializers[K2: KafkaMessageKey, V2](
      key: KeySerializer[F, K2],
      value: ValueSerializer[F, V2]
  ): InstrumentedKafkaProducer[F, K2, V2]
}

/** Producer operation instrumentation without a bound client. The callback must publish the supplied prepared records
  * so tracing headers are propagated. Submission transfers completion ownership to the returned await; only its first
  * terminal evaluation completes telemetry. No background acknowledgment is started.
  */
sealed trait ProducerTelemetry[F[_]] {
  def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

  /** Additive actual-send hook for separately owned physical sends. Do not recount records observed by [[produce]]. */
  def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit]
}

/** Consumer operation instrumentation without a bound client. Processing does not deliver or commit records; receive
  * counts delivery once per invocation. Empty batches and offset maps evaluate the supplied effect directly.
  */
sealed trait ConsumerTelemetry[F[_]] {
  def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A]
  final def process[K: KafkaMessageKey, V, A](record: CommittableConsumerRecord[F, K, V])(fa: F[A]): F[A] =
    process(record.record)(fa)
  def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]
  final def receiveCommittable[K: KafkaMessageKey, V, A](records: Chunk[CommittableConsumerRecord[F, K, V]])(
      fa: F[A]
  ): F[A] =
    receive(records.map(_.record))(fa)
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A]
  private[otel4s] def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A]

  private[otel4s] final def bind[K: KafkaMessageKey, V]: KafkaConsumerOperations[F, K, V] =
    new KafkaConsumerOperations[F, K, V] {
      def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = ConsumerTelemetry.this.process(record)(fa)
      def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
        ConsumerTelemetry.this.processBatch(records)(fa)
      def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = ConsumerTelemetry.this.receive(records)(fa)
      def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = ConsumerTelemetry.this.commit(records)(fa)
      def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
        ConsumerTelemetry.this.commitOffsets(offsets)(fa)
    }
}
