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

import java.util.UUID

import cats.effect.{Async, Resource}
import cats.effect.std.Dispatcher
import cats.syntax.all._
import fs2.kafka.{ConsumerSettings, ProducerSettings}
import fs2.kafka.otel4s.metrics.internal.ClientMetricsBridge
import org.apache.kafka.clients.CommonClientConfigs
import org.typelevel.otel4s.metrics.Meter

/** Forwards Kafka's own client metrics, such as consumer lag, fetch rate, or request latency, to otel4s.
  *
  * Instrument names, types, and attributes match the OpenTelemetry Java `kafka-clients` instrumentation
  * (`KafkaTelemetry`), so existing dashboards keep working: for example `kafka.consumer.records_consumed_total` or
  * `kafka.producer.record_send_total`. Kafka metric tags become attributes, and `messaging.kafka.cluster.id` is added
  * once the client learns the cluster id.
  *
  * Kafka creates its metrics reporters from string properties, so the settings returned by [[consumerSettings]] and
  * [[producerSettings]] carry an id that binds Kafka's reporter to this instance. Keep this instance alive for longer
  * than the clients created with those settings; once it is released, clients created with them record nothing.
  */
sealed trait KafkaClientMetrics[F[_]] {

  /** Adds the properties that forward the consumer's client metrics. */
  def consumerSettings[K, V](settings: ConsumerSettings[F, K, V]): ConsumerSettings[F, K, V]

  /** Adds the properties that forward the producer's client metrics. Works for transactional producers too. */
  def producerSettings[K, V](settings: ProducerSettings[F, K, V]): ProducerSettings[F, K, V]

}

object KafkaClientMetrics {

  /** A [[KafkaClientMetrics]] that leaves settings unchanged. */
  def noop[F[_]]: KafkaClientMetrics[F] =
    new KafkaClientMetrics[F] {
      def consumerSettings[K, V](settings: ConsumerSettings[F, K, V]): ConsumerSettings[F, K, V] = settings
      def producerSettings[K, V](settings: ProducerSettings[F, K, V]): ProducerSettings[F, K, V] = settings
    }

  private[otel4s] def resource[F[_]: Async](meter: Meter[F]): Resource[F, KafkaClientMetrics[F]] =
    for {
      dispatcher <- Dispatcher.parallel[F]
      id <- Resource.eval(Async[F].delay(UUID.randomUUID().toString))
      _ <- Resource.make(
        Async[F].delay {
          val bridge = new ClientMetricsBridge[F](meter, dispatcher)
          KafkaClientMetricsReporter.register(id, bridge)
          bridge
        }
      )(bridge => Async[F].delay(KafkaClientMetricsReporter.unregister(id)) *> bridge.close)
    } yield new Impl[F](id)

  final private class Impl[F[_]](id: String) extends KafkaClientMetrics[F] {

    def consumerSettings[K, V](settings: ConsumerSettings[F, K, V]): ConsumerSettings[F, K, V] =
      settings.withProperties(properties(settings.properties))

    def producerSettings[K, V](settings: ProducerSettings[F, K, V]): ProducerSettings[F, K, V] =
      settings.withProperties(properties(settings.properties))

    private def properties(existing: Map[String, String]): Map[String, String] = {
      val reporter = classOf[KafkaClientMetricsReporter].getName
      val reporters = existing
        .get(CommonClientConfigs.METRIC_REPORTER_CLASSES_CONFIG)
        .map(_.split(",").map(_.trim).filter(_.nonEmpty).toList)
        .getOrElse(Nil)

      Map(
        CommonClientConfigs.METRIC_REPORTER_CLASSES_CONFIG -> (reporters.filterNot(_ == reporter) :+ reporter)
          .mkString(","),
        KafkaClientMetricsReporter.IdProperty -> id
      )
    }

  }

}
