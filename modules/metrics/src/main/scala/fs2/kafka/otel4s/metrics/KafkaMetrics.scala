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

import cats.effect.{Async, Resource}
import cats.syntax.all._
import fs2.kafka.{KafkaConsumer, KafkaProducer}
import fs2.kafka.otel4s.metrics.internal.{Instruments, MeteredKafkaProducer}
import org.typelevel.otel4s.metrics.{Counter, Histogram, Meter, MeterProvider}
import org.typelevel.otel4s.semconv.attributes.ServerAttributes
import org.typelevel.otel4s.{Attribute, Attributes}

/** A [[KafkaMetrics]] is created from an otel4s [[org.typelevel.otel4s.metrics.MeterProvider]] using an instrumentation
  * scope managed entirely by this library. It records two kinds of metrics:
  *
  *   - OpenTelemetry messaging metrics for metered producers and consumers: `messaging.client.operation.duration`,
  *     `messaging.client.sent.messages`, `messaging.client.consumed.messages`, and `messaging.process.duration`;
  *   - Kafka's own client metrics through [[clientMetrics]], named like the OpenTelemetry Java `kafka-clients`
  *     instrumentation.
  *
  * Metered producers and consumers are still fs2-kafka producers and consumers, so they compose with tracing:
  * {{{
  * val producer = kafkaTracer.producer(kafkaMetrics.producer(kafkaProducer))
  * val consumer = kafkaTracer.consumer(kafkaMetrics.consumer(kafkaConsumer))
  * }}}
  *
  * @see
  *   [[https://opentelemetry.io/docs/specs/semconv/messaging/messaging-metrics/]]
  *
  * @see
  *   [[https://opentelemetry.io/docs/specs/semconv/messaging/kafka/]]
  */
sealed trait KafkaMetrics[F[_]] {

  /** Wraps a producer to record `messaging.client.operation.duration` and `messaging.client.sent.messages` for every
    * `produce` call, including transactional ones.
    *
    * The duration covers both stages of `produce`, until Kafka acknowledges the records, so callers should evaluate the
    * returned await effect, for example via `producer.produce(records).flatten`. Sent messages are counted once the
    * outcome is known, with `error.type` on failure.
    */
  def producer[K, V](producer: KafkaProducer.WithSettings[F, K, V]): KafkaProducer.WithSettings[F, K, V]

  /** Wraps a consumer to record `messaging.client.consumed.messages` and the `settle` (commit) operation duration, and
    * to measure `messaging.process.duration` around explicitly wrapped processing. See [[MeteredKafkaConsumer]].
    */
  def consumer[K, V](consumer: KafkaConsumer[F, K, V]): MeteredKafkaConsumer[F, K, V]

  /** Forwards Kafka's own client metrics to otel4s while the resource is in use. See [[KafkaClientMetrics]]. */
  def clientMetrics: Resource[F, KafkaClientMetrics[F]]

}

object KafkaMetrics {

  /** Configuration for [[KafkaMetrics]].
    *
    * Constant attributes configured here are attached to every messaging measurement. They are not added to Kafka
    * client metrics, which keep the attributes of the Java instrumentation.
    */
  sealed trait Config {

    private[otel4s] def meterName: String
    private[otel4s] def constAttributes: Attributes

    /** Replaces the constant attributes attached to every messaging measurement. */
    def withConstAttributes(attributes: Attributes): Config

    /** Appends constant attributes to every messaging measurement. */
    def addConstAttributes(head: Attribute[?], tail: Attribute[?]*): Config

    /** Adds `server.address` and, when provided, `server.port` to messaging measurements.
      *
      * @example
      *   {{{
      * val config = KafkaMetrics.Config.default.withServerAddress("kafka.internal", Some(9092))
      *   }}}
      */
    def withServerAddress(serverAddress: String, serverPort: Option[Int]): Config =
      addConstAttributes(
        ServerAttributes.ServerAddress(serverAddress),
        ServerAttributes.ServerPort.maybe(serverPort.map(_.toLong)).toList: _*
      )

    /** Adds the first broker from a Kafka `bootstrap.servers` value to messaging measurements.
      *
      * For a `host:port` entry, `server.address` and `server.port` are set separately. If the first entry has no port,
      * only `server.address` is set. Any later comma-separated brokers are ignored.
      */
    def withBootstrapServers(bootstrapServers: String): Config =
      Config.parseBootstrapServers(bootstrapServers) match {
        case Some((serverAddress, serverPort)) => withServerAddress(serverAddress, serverPort)
        case None                              => this
      }

  }

  object Config {

    val default: Config =
      ConfigImpl(meterName = "fs2.kafka", constAttributes = Attributes.empty)

    final private case class ConfigImpl(meterName: String, constAttributes: Attributes) extends Config {

      override def withConstAttributes(attributes: Attributes): Config =
        copy(constAttributes = attributes)

      override def addConstAttributes(head: Attribute[?], tail: Attribute[?]*): Config =
        copy(constAttributes = constAttributes + head ++ tail)

    }

    private[metrics] def parseBootstrapServers(bootstrapServers: String): Option[(String, Option[Int])] =
      bootstrapServers.split(",").headOption.map(_.trim).filter(_.nonEmpty).map { firstServer =>
        firstServer.split(":") match {
          case Array(host, port) =>
            port.toIntOption match {
              case Some(value) => (host, Some(value))
              case None        => (firstServer, None)
            }
          case Array(host) => (host, None)
          case _           => (firstServer, None)
        }
      }

  }

  def apply[F[_]](implicit ev: KafkaMetrics[F]): KafkaMetrics[F] = ev

  /** Creates a library-managed [[KafkaMetrics]] from the implicit otel4s
    * [[org.typelevel.otel4s.metrics.MeterProvider]].
    */
  def create[F[_]: Async: MeterProvider](config: Config): F[KafkaMetrics[F]] =
    MeterProvider[F]
      .meter(config.meterName)
      .withVersion(BuildInfo.version)
      .get
      .flatMap { implicit meter =>
        Instruments.create[F](config.constAttributes).map(instruments => new Impl[F](instruments))
      }

  /** Creates a library-managed [[KafkaMetrics]] from the implicit otel4s
    * [[org.typelevel.otel4s.metrics.MeterProvider]].
    */
  def resource[F[_]: Async: MeterProvider](config: Config): Resource[F, KafkaMetrics[F]] =
    Resource.eval(create(config))

  /** Creates a no-op [[KafkaMetrics]].
    *
    * Wrapped producers and consumers keep their behavior but record nothing, and [[KafkaMetrics.clientMetrics]] leaves
    * settings unchanged.
    */
  def noop[F[_]: Async]: KafkaMetrics[F] =
    new Impl[F](
      new Instruments[F](Histogram.noop, Counter.noop, Counter.noop, Histogram.noop, Attributes.empty)
    )(Async[F], Meter.noop[F]) {
      override def clientMetrics: Resource[F, KafkaClientMetrics[F]] =
        Resource.pure(KafkaClientMetrics.noop[F])
    }

  private class Impl[F[_]: Async: Meter](instruments: Instruments[F]) extends KafkaMetrics[F] {

    override def producer[K, V](producer: KafkaProducer.WithSettings[F, K, V]): KafkaProducer.WithSettings[F, K, V] =
      new MeteredKafkaProducer[F, K, V](producer, instruments)

    override def consumer[K, V](consumer: KafkaConsumer[F, K, V]): MeteredKafkaConsumer[F, K, V] =
      new MeteredKafkaConsumer.Impl[F, K, V](consumer, instruments)

    override def clientMetrics: Resource[F, KafkaClientMetrics[F]] =
      KafkaClientMetrics.resource[F](Meter[F])

  }

}
