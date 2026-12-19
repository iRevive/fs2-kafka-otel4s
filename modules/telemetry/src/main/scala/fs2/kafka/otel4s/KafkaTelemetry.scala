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

import cats.effect.{Resource, Temporal}
import cats.syntax.all._
import fs2.kafka._
import fs2.kafka.otel4s.internal.{KafkaBootstrapServers, KafkaObservation, KafkaOperationRunner}
import fs2.kafka.otel4s.metrics.{ConsumerMetrics, KafkaMetrics, ProducerMetrics}
import fs2.kafka.otel4s.metrics.internal.KafkaMetricObservation
import fs2.kafka.otel4s.trace.internal.ConsumerOperationExecutor
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.trace.internal.KafkaTracing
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

  /** Selects signals independently. Signal-specific settings are retained; a common endpoint, when set, overrides their
    * endpoint settings at factory creation.
    */
  sealed trait Config {
    private[otel4s] def tracing: Option[KafkaTracer.Config]
    private[otel4s] def metrics: Option[KafkaMetrics.Config]
    private[otel4s] def server: Option[(String, Option[Int])]

    /** Enables tracing with the supplied span and propagation policy. */
    def withTracing(config: KafkaTracer.Config): Config

    /** Disables spans and header propagation. Metrics remain independently configured. */
    def withoutTracing: Config

    /** Enables metrics with the supplied per-measurement policy. */
    def withMetrics(config: KafkaMetrics.Config): Config

    /** Disables measurements. Span creation and propagation remain independently configured. */
    def withoutMetrics: Config

    /** Common logical broker endpoint. Applied to each enabled signal after its individual configuration. */
    def withServerAddress(address: String, port: Option[Int]): Config

    /** Uses the first bootstrap broker as the common logical endpoint. A host without a port clears a previous port; an
      * empty first entry preserves the configuration.
      */
    def withBootstrapServers(bootstrapServers: String): Config =
      KafkaBootstrapServers.parse(bootstrapServers) match {
        case Some((address, port)) => withServerAddress(address, port)
        case None                  => this
      }
  }
  object Config {

    /** Enables tracing and metrics with their independent default configurations. */
    def default: Config =
      Impl(
        tracing = Some(KafkaTracer.Config.default),
        metrics = Some(KafkaMetrics.Config.default),
        server = None
      )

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

  /** Creates enabled signals only. Both provider capabilities are required by this combined factory; use the standalone
    * factories when only one capability is available. Exporters, readers and samplers belong to the backend.
    */
  def create[F[_]: Temporal: TracerProvider: MeterProvider: ContextManager](
      config: Config
  ): F[KafkaTelemetry[F]] = {
    val tracing =
      config.tracing.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })

    val metrics =
      config.metrics.map(c => config.server.fold(c) { case (address, port) => c.withServerAddress(address, port) })

    for {
      metricHandle <- metrics.traverse(c => KafkaMetricObservation.create[F](c))
      tracingHandle <- tracing.traverse(KafkaTracing.create[F])
    } yield new Impl(tracingHandle, metricHandle)
  }

  def resource[F[_]: Temporal: TracerProvider: MeterProvider: ContextManager](
      config: Config
  ): Resource[F, KafkaTelemetry[F]] = Resource.eval(create(config))

  private final class Impl[F[_]: Temporal](
      tracing: Option[KafkaTracing[F]],
      metrics: Option[KafkaMetricObservation[F]]
  ) extends KafkaTelemetry[F] {
    private val tracer = tracing.fold(KafkaTracer.noop[F])(KafkaTracer.fromTracing[F])
    private val observation: KafkaObservation[F] = metrics.getOrElse(KafkaObservation.noop[F])
    private val metricHandle = KafkaMetrics.fromObservation(
      observation,
      (topic, partition, error) => metrics.fold(Temporal[F].unit)(_.recordSendAttempt(topic, partition, error))
    )
    private val runner = new KafkaOperationRunner[F](observation)

    def producerSpans(metadata: ProducerMetadata.Provider[F]): ProducerSpans[F] = tracer.producerSpans(metadata)
    def consumerSpans(metadata: ConsumerMetadata.Provider[F]): ConsumerSpans[F] = tracer.consumerSpans(metadata)
    def producerMetrics: ProducerMetrics[F] = metricHandle.producerMetrics
    def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F] = metricHandle.consumerMetrics(groupId)

    def producer[K: KafkaMessageKey, V](
        producer: KafkaProducer.WithSettings[F, K, V]
    ): InstrumentedKafkaProducer[F, K, V] =
      InstrumentedKafkaProducer.create(producer, this, tracing, metrics.nonEmpty)

    def consumer[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V] = {
      val metadata =
        if (tracing.isDefined) ConsumerMetadata.Provider.fromConsumer(consumer)
        else ConsumerMetadata.Provider.constant[F](ConsumerMetadata(None, consumer.settings.properties.get("group.id")))
      InstrumentedKafkaConsumer.create(consumer, consumerExecutor(metadata).bind[K, V])
    }

    def producerTelemetry(metadata: ProducerMetadata.Provider[F]): ProducerTelemetry[F] =
      ProducerTelemetry.create(
        tracing.map(_.producer(metadata)),
        metrics.map(_ => metricHandle.producerMetrics),
        runner
      )

    def consumerTelemetry(metadata: ConsumerMetadata.Provider[F]): ConsumerTelemetry[F] =
      ConsumerTelemetry.fromExecutor(consumerExecutor(metadata))

    private def consumerExecutor(metadata: ConsumerMetadata.Provider[F]): ConsumerOperationExecutor[F] =
      new ConsumerOperationExecutor(metadata, tracing.map(_.consumer), observation)

  }
}
