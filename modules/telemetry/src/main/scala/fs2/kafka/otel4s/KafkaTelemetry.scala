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
  KafkaConsumerOperations,
  KafkaProducerBinding,
  KafkaProducerClient,
  KafkaProducerDelegate
}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import fs2.kafka.otel4s.metrics.{ConsumerMetrics, KafkaMetrics, ProducerMetrics}
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.trace.internal.{ConsumerOperationExecutor, KafkaTracing}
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
  sealed trait Config[F[_]] {
    private[otel4s] def tracing: Option[KafkaTracer.Config]
    private[otel4s] def metrics: Option[KafkaMetrics.Config[F]]
    private[otel4s] def server: Option[(String, Option[Int])]
    def withTracing(config: KafkaTracer.Config): Config[F]
    def withoutTracing: Config[F]
    def withMetrics(config: KafkaMetrics.Config[F]): Config[F]
    def withoutMetrics: Config[F]

    /** Common logical broker endpoint. Applied to each enabled signal after its individual configuration. */
    def withServerAddress(address: String, port: Option[Int]): Config[F]
  }
  object Config {

    /** Enables default tracing alongside the supplied metrics configuration, including its diagnostic sink. */
    def default[F[_]](metrics: KafkaMetrics.Config[F]): Config[F] =
      Impl(Some(KafkaTracer.Config.default), Some(metrics), None)
    private final case class Impl[F[_]](
        tracing: Option[KafkaTracer.Config],
        metrics: Option[KafkaMetrics.Config[F]],
        server: Option[(String, Option[Int])]
    ) extends Config[F] {
      def withTracing(config: KafkaTracer.Config): Config[F] = copy(tracing = Some(config))
      def withoutTracing: Config[F] = copy(tracing = None)
      def withMetrics(config: KafkaMetrics.Config[F]): Config[F] = copy(metrics = Some(config))
      def withoutMetrics: Config[F] = copy(metrics = None)
      def withServerAddress(address: String, port: Option[Int]): Config[F] = copy(server = Some(address -> port))
    }
  }

  /** The metrics configuration's diagnostic sink should be bounded and independent of these instruments. Runtime metric
    * recording failures are reported once and contained; exporter, resource, sampler, and reader configuration stays
    * with the backend. Although disabled providers are not initialized, this combined factory requires both provider
    * capabilities; use the standalone factories when only one capability is available.
    */
  def create[F[_]: Temporal: TracerProvider: MeterProvider: ContextManager](
      config: Config[F]
  ): F[KafkaTelemetry[F]] = {
    val tracing =
      config.tracing.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })
    val metrics =
      config.metrics.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })
    for {
      metricHandle <- metrics.traverse(c => KafkaMetrics.create[F](c))
      tracingHandle <- tracing.traverse(KafkaTracing.create[F])
    } yield new Impl(tracingHandle, metricHandle)
  }

  def resource[F[_]: Temporal: TracerProvider: MeterProvider: ContextManager](
      config: Config[F]
  ): Resource[F, KafkaTelemetry[F]] = Resource.eval(create(config))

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
      val metadata =
        if (tracing.isDefined) ProducerMetadata.Provider.fromProducer(producer)
        else ProducerMetadata.Provider.constant[F](ProducerMetadata(None))
      val operations = producerTelemetry(metadata)
      val prepared = tracing.map(_.producer(metadata))
      val client = Option.when(tracing.nonEmpty || metrics.nonEmpty)(
        new KafkaProducerClient[F, K, V](producer, records => operations.produce(records)(producer.produce))
      )
      new KafkaProducerDelegate[F, K, V](producer) with InstrumentedKafkaProducer[F, K, V] with KafkaProducerBinding {
        val underlying: KafkaProducer.WithSettings[F, K, V] = producer
        val spans: ProducerSpans[F] =
          prepared.fold(ProducerSpans.noop[F])(value => ProducerSpans(value))
        def injectHeaders(record: ProducerRecord[K, V]): F[ProducerRecord[K, V]] =
          prepared.fold(Temporal[F].pure(record))(_.injectHeaders(record))
        def injectHeaders(records: ProducerRecords[K, V]): F[ProducerRecords[K, V]] =
          prepared.fold(Temporal[F].pure(records))(_.injectHeaders(records))
        override def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] =
          operations.produce(records)(underlying.produce)
        override def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
          client.fold(underlying.produceTransactionally(records))(_.produceTransactionally(records))
        override def produceAndCommitTransactionally(
            records: TransactionalProducerRecords[F, K, V]
        ): F[ProducerResult[K, V]] =
          client.fold(underlying.produceAndCommitTransactionally(records))(_.produceAndCommitTransactionally(records))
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

    def consumerTelemetry(metadata: ConsumerMetadata.Provider[F]): ConsumerTelemetry[F] =
      new ConsumerOperationExecutor[F](
        metadata,
        tracing.map(_.consumer),
        observation,
        operation => metrics.exists(_.observesConsumer(operation))
      ) with ConsumerTelemetry[F]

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
