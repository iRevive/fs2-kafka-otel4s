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

import cats.effect.{Clock, Concurrent, Resource}
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.internal.{KafkaObservation, KafkaConsumerOperations, KafkaProducerClient, KafkaOperation}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.trace._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

/** Configures both signals and binds one operation owner to each client. Standalone KafkaTracer and KafkaMetrics remain
  * independently usable. Providers and the implicit context manager must belong to the same telemetry instance for
  * scope propagation and exemplars. Disabled signals do not initialize their provider.
  */
sealed trait KafkaTelemetry[F[_]] {
  def producer[K: KafkaMessageKey, V](producer: KafkaProducer.WithSettings[F, K, V]): KafkaProducerTelemetry[F, K, V]
  def consumer[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): KafkaConsumerTelemetry[F, K, V]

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
  def create[F[_]: Concurrent: Clock: TracerProvider: MeterProvider: ContextManager](
      config: Config,
      reportError: Throwable => F[Unit]
  ): F[KafkaTelemetry[F]] = {
    val tracing =
      config.tracing.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })
    val metrics =
      config.metrics.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })
    for {
      metricHandle <- metrics.traverse(c => KafkaMetrics.create[F](c, reportError))
      tracer <- tracing.traverse(c =>
        KafkaTracer.instrumented[F](c, metricHandle.fold(KafkaObservation.noop[F])(_.observation))
      )
    } yield new Impl(tracer, metricHandle)
  }

  def resource[F[_]: Concurrent: Clock: TracerProvider: MeterProvider: ContextManager](
      config: Config,
      reportError: Throwable => F[Unit]
  ): Resource[F, KafkaTelemetry[F]] = Resource.eval(create(config, reportError))

  private final class Impl[F[_]: Concurrent](
      tracer: Option[KafkaTracer[F]],
      metrics: Option[KafkaMetrics[F]]
  ) extends KafkaTelemetry[F] {
    def producer[K: KafkaMessageKey, V](
        producer: KafkaProducer.WithSettings[F, K, V]
    ): KafkaProducerTelemetry[F, K, V] = {
      val metadata = ProducerMetadata.Provider.fromProducer(producer)
      val operations = producerTelemetry(metadata)
      val client = new KafkaProducerClient[F, K, V](producer, records => operations.produce(records)(producer.produce))
      new KafkaProducerTelemetry[F, K, V] {
        val underlying: KafkaProducer.WithSettings[F, K, V] = producer
        def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] = client.produce(records)
        def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
          client.produceTransactionally(records)
        def produceAndCommitTransactionally(records: TransactionalProducerRecords[F, K, V]): F[ProducerResult[K, V]] =
          client.produceAndCommitTransactionally(records)
        def withSerializers[K2: KafkaMessageKey, V2](
            key: KeySerializer[F, K2],
            value: ValueSerializer[F, V2]
        ): KafkaProducerTelemetry[F, K2, V2] =
          Impl.this.producer(underlying.withSerializers(key, value))
      }
    }
    def consumer[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): KafkaConsumerTelemetry[F, K, V] = {
      val metadata =
        if (tracer.isDefined) ConsumerMetadata.Provider.fromConsumer(consumer)
        else ConsumerMetadata.Provider.constant[F](ConsumerMetadata(None, consumer.settings.properties.get("group.id")))
      KafkaConsumerTelemetry.create(consumer, consumerTelemetry(metadata).bind[K, V])
    }

    def producerTelemetry(metadata: ProducerMetadata.Provider[F]): ProducerTelemetry[F] = {
      val spans = tracer.map(_.producerSpans(metadata))
      val measured = metrics.map(_.producerMetrics)
      new ProducerTelemetry[F] {
        def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
            send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
        ): F[F[ProducerResult[K, V]]] =
          spans match {
            case Some(value) => value.produce(records)(send)
            case None        => measured.fold(send(records))(_.produce(records)(send))
          }
        def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
          measured.fold(Concurrent[F].unit)(_.recordSendAttempt(topic, partition, error))
      }
    }

    def consumerTelemetry(metadata: ConsumerMetadata.Provider[F]): ConsumerTelemetry[F] = {
      val spans = tracer.map(_.consumerSpans(metadata))
      new ConsumerTelemetry[F] {
        private def measured[A](operation: KafkaOperation, empty: Boolean)(fa: F[A])(
            run: fs2.kafka.otel4s.metrics.ConsumerMetrics[F] => F[A]
        ): F[A] =
          if (empty) fa
          else
            metrics
              .filter(_.observesConsumer(operation))
              .fold(fa)(value => metadata.get.flatMap(m => run(value.consumerMetrics(m.groupId))))

        def process[K: KafkaMessageKey, V, A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] =
          spans.fold(measured(KafkaOperation.Process, false)(fa)(_.process(record)(fa)))(_.process(record)(fa))
        def processBatch[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          spans.fold(measured(KafkaOperation.Process, records.isEmpty)(fa)(_.processBatch(records)(fa)))(
            _.processBatch(records)(fa)
          )
        def receive[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          spans
            .fold(measured(KafkaOperation.Receive, records.isEmpty)(fa)(_.receive(records)(fa)))(_.receive(records)(fa))
        def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
          spans.fold(measured(KafkaOperation.Commit, offsets.isEmpty)(fa)(_.commitOffsets(offsets)(fa)))(
            _.commitOffsets(offsets)(fa)
          )
        private[otel4s] def commit[K: KafkaMessageKey, V, A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
          spans.fold(measured(KafkaOperation.Commit, records.isEmpty)(fa)(_.commit(records)(fa)))(_.commit(records)(fa))
      }
    }

  }
}

/** A producer handle with explicit operation methods. It does not inherit the entire upstream producer interface;
  * configure the raw client through underlying, and rebind serializers here to retain key-type evidence. Send
  * spans/histograms finish at the first terminal await; abandoned awaits remain unfinished. These operations do not
  * automatically count per-record sends because aggregate batch outcomes cannot identify partial attempts.
  */
sealed trait KafkaProducerTelemetry[F[_], K, V] {
  def underlying: KafkaProducer.WithSettings[F, K, V]
  def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]]
  def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]]
  def produceAndCommitTransactionally(records: TransactionalProducerRecords[F, K, V]): F[ProducerResult[K, V]]
  def withSerializers[K2: KafkaMessageKey, V2](
      key: KeySerializer[F, K2],
      value: ValueSerializer[F, V2]
  ): KafkaProducerTelemetry[F, K2, V2]
}

/** Producer operation instrumentation without a bound client. The callback must publish the supplied prepared records
  * so tracing headers are propagated. Submission transfers completion ownership to the returned await; only its first
  * terminal evaluation completes telemetry. No background acknowledgment is started.
  */
sealed trait ProducerTelemetry[F[_]] {
  def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

  /** Explicit actual-send hook; aggregate produce calls cannot identify per-record attempts. */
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
