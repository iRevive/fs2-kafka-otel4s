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
import fs2.kafka._
import fs2.kafka.otel4s.internal.{KafkaObservation, KafkaConsumerOperations}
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
      tracer: Option[KafkaTracer.Instrumented[F]],
      metrics: Option[KafkaMetrics[F]]
  ) extends KafkaTelemetry[F] {
    def producer[K: KafkaMessageKey, V](
        producer: KafkaProducer.WithSettings[F, K, V]
    ): KafkaProducerTelemetry[F, K, V] = {
      val traced: KafkaProducer.WithSettings[F, K, V] =
        tracer.fold(metrics.fold(producer)(_.producer(producer)))(_.producer(producer))
      new KafkaProducerTelemetry[F, K, V] {
        val underlying: KafkaProducer.WithSettings[F, K, V] = producer
        def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] = traced.produce(records)
        def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
          traced.produceTransactionally(records)
        def produceAndCommitTransactionally(records: TransactionalProducerRecords[F, K, V]): F[ProducerResult[K, V]] =
          traced.produceAndCommitTransactionally(records)
        def withSerializers[K2: KafkaMessageKey, V2](
            key: KeySerializer[F, K2],
            value: ValueSerializer[F, V2]
        ): KafkaProducerTelemetry[F, K2, V2] =
          Impl.this.producer(underlying.withSerializers(key, value))
      }
    }
    def consumer[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): KafkaConsumerTelemetry[F, K, V] = {
      tracer.fold(
        metrics.fold(KafkaConsumerTelemetry.create(consumer, KafkaConsumerOperations.noop[F, K, V]))(
          _.consumer(consumer)
        )
      )(_.consumerTelemetry(consumer))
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
