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

import cats.effect.{Resource, Temporal}
import cats.syntax.all._
import fs2.kafka._
import fs2.kafka.otel4s.InstrumentedKafkaConsumer
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.metrics.internal.{ConsumerMetricExecutor, KafkaMetricObservation}
import org.typelevel.otel4s.metrics.MeterProvider

/** Metrics-only operation instrumentation. It requires no tracer, context manager, or KafkaMessageKey instance.
  * Handler/commit effects are evaluated once per invocation. Send duration retains fs2-kafka's two-stage await
  * contract. Sent counts record successful outer submissions; partial failed/canceled submissions are omitted.
  */
sealed trait KafkaMetrics[F[_]] {

  /** Binds metrics to an original raw producer without tracing capabilities or key rendering. Serializer rebinding
    * retains this metrics policy. Bind the original producer once to give each operation one instrumentation owner.
    */
  def producer[K, V](raw: KafkaProducer.WithSettings[F, K, V]): KafkaProducer.WithSettings[F, K, V]

  /** Binds managed delivery, processing and commits to a consumer without tracing capabilities. */
  def consumer[K, V](raw: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V]

  /** Low-level producer operations. Broker and destination policies come from this factory's configuration. */
  def producerMetrics: ProducerMetrics[F]

  /** Low-level consumer operations bound to the group that produced the records and offsets. */
  def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F]

}

object KafkaMetrics {
  sealed trait Destination
  object Destination {
    final case class Name(value: String) extends Destination
    final case class Template(value: String) extends Destination
  }

  /** Controls metrics independently of span configuration. Concrete topic names are omitted by default; opt into known
    * bounded names or provide a low-cardinality template mapping. Partition IDs are independently opt-in. No arbitrary
    * span attributes are accepted.
    */
  sealed trait Config {

    private[metrics] def measurementSetup: MetricContext => Option[MeasurementSetup]

    /** Replaces the measurement policy, including earlier destination/partition settings and modifiers. `None`
      * suppresses one complete duration or one destination count bucket. This also replaces earlier disable helpers.
      * Hooks run at duration completion or count recording and must be deterministic and non-throwing. Suppression does
      * not skip business effects or duration tracking. Empty inputs skip hooks. Suppressed measurements still resolve
      * metadata and run the policy.
      */
    def withMeasurementSetup(f: MetricContext => Option[MeasurementSetup]): Config

    /** Wraps the current policy. The modifier receives its result, including `None`, and may change or suppress it.
      * Modifiers and disable helpers compose in call order; later policies may restore suppressed setups. Later
      * dimension helpers transform only retained setups.
      */
    def modifyMeasurementSetup(f: (MetricContext, Option[MeasurementSetup]) => Option[MeasurementSetup]): Config

    /** Logical broker or service address included in measurements, when configured. */
    def serverAddress: Option[String]

    /** Logical service port included alongside [[serverAddress]], when configured. */
    def serverPort: Option[Int]

    /** Disables record and batch processing durations. Handler execution and delivery counts are preserved. */
    final def withoutProcessing: Config =
      modifyMeasurementSetup { (ctx, setup) =>
        if (ctx.measurement == Measurement.ProcessDuration) None else setup
      }

    /** Disables logical send durations. Submission and acknowledgment still execute, and [[withoutSentCounts]]
      * independently controls message counts.
      */
    final def withoutSends: Config =
      modifyMeasurementSetup { (ctx, setup) =>
        if (ctx.measurement == Measurement.SendDuration) None else setup
      }

    /** Disables offset-commit durations. Commit effects still execute. */
    final def withoutCommits: Config =
      modifyMeasurementSetup { (ctx, setup) =>
        if (ctx.measurement == Measurement.CommitDuration) None else setup
      }

    /** Disables delivered-message counts. Processing durations remain independently configured. */
    final def withoutDeliveryCounts: Config =
      modifyMeasurementSetup { (ctx, setup) =>
        if (ctx.measurement == Measurement.DeliveredMessages) None else setup
      }

    /** Disables automatic submission counts and explicit per-record send counts. Send durations are configured
      * separately.
      */
    final def withoutSentCounts: Config =
      modifyMeasurementSetup { (ctx, setup) =>
        ctx.measurement match {
          case Measurement.SubmittedMessages | Measurement.SendAttempt => None
          case _                                                       => setup
        }
      }

    /** Replaces topic-label projection on retained setups from the current policy. Return a bounded
      * [[Destination.Name]], a low-cardinality [[Destination.Template]], or `None` to omit the destination. Templates
      * suppress concrete names and partitions. Multi-topic operations retain a template only when every topic maps to
      * the same template.
      *
      * Mapping functions must be deterministic and non-throwing. Disabled measurements skip mapping.
      *
      * @example
      *   {{{
      * KafkaMetrics.Config.default.withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}")))
      *   }}}
      */
    def withDestinationMapping(mapping: String => Option[Destination]): Config

    /** Includes concrete names only for the supplied bounded set of topics. Other topics omit destination labels.
      * Partition IDs remain independently controlled by [[withPartitionIds]].
      */
    def withDestinationNames(topics: Set[String]): Config =
      withDestinationMapping(topic => Option.when(topics(topic))(Destination.Name(topic)))

    /** Enables uniquely known partition IDs alongside concrete destination names. Disabled by default. Unnamed
      * destinations, templates, and unknown or ambiguous partitions omit the partition label.
      */
    def withPartitionIds: Config

    /** Disables partition labels while retaining the configured destination-name and template policies. */
    def withoutPartitionIds: Config

    /** Sets the logical broker or service endpoint on measurements. Replaces the previous address and port, clearing
      * the previous port when `None` is supplied. For a Kafka `bootstrap.servers` value, use [[withBootstrapServers]].
      *
      * @example
      *   {{{
      * KafkaMetrics.Config.default.withServerAddress("kafka.internal", Some(9092))
      *   }}}
      */
    def withServerAddress(address: String, port: Option[Int]): Config

    /** Uses the first broker from a Kafka `bootstrap.servers` value as the logical service endpoint. A `host:port`
      * entry supplies the address and port separately. A host without a port clears a previously configured port. Later
      * comma-separated brokers are ignored. An empty first entry preserves the configuration.
      *
      * @example
      *   {{{
      * KafkaMetrics.Config.default.withBootstrapServers("kafka-1:9092,kafka-2:9092")
      *   }}}
      */
    def withBootstrapServers(bootstrapServers: String): Config =
      KafkaBootstrapServers.parse(bootstrapServers) match {
        case Some((address, port)) => withServerAddress(address, port)
        case None                  => this
      }
  }
  object Config {

    /** Enables duration and message-count metrics with destination and partition dimensions omitted. */
    def default: Config =
      Impl(
        measurementSetup = _ => Some(MeasurementSetup.default),
        serverAddress = None,
        serverPort = None
      )

    private final case class Impl(
        measurementSetup: MetricContext => Option[MeasurementSetup],
        serverAddress: Option[String],
        serverPort: Option[Int]
    ) extends Config {
      def withMeasurementSetup(f: MetricContext => Option[MeasurementSetup]): Config = copy(measurementSetup = f)
      def modifyMeasurementSetup(f: (MetricContext, Option[MeasurementSetup]) => Option[MeasurementSetup]): Config =
        copy(measurementSetup = ctx => f(ctx, measurementSetup(ctx)))
      def withDestinationMapping(mapping: String => Option[Destination]): Config =
        modifyMeasurementSetup((_, setup) => setup.map(_.withDestinationMapping(mapping)))
      def withPartitionIds: Config = modifyMeasurementSetup((_, setup) => setup.map(_.withPartitionIds(true)))
      def withoutPartitionIds: Config = modifyMeasurementSetup((_, setup) => setup.map(_.withPartitionIds(false)))
      def withServerAddress(address: String, port: Option[Int]): Config =
        copy(serverAddress = Some(address), serverPort = port)
    }
  }

  def create[F[_]: Temporal: MeterProvider](
      config: Config
  ): F[KafkaMetrics[F]] =
    KafkaMetricObservation.create[F](config).map { observation =>
      fromObservation(observation, observation.recordSendAttempt)
    }

  private[otel4s] def fromObservation[F[_]: Temporal](
      observation: KafkaObservation[F],
      attempted: (String, Option[Int], Option[Throwable]) => F[Unit]
  ): KafkaMetrics[F] = new Impl(observation, attempted)

  def resource[F[_]: Temporal: MeterProvider](
      config: Config
  ): Resource[F, KafkaMetrics[F]] =
    Resource.eval(create(config))

  private final class Impl[F[_]: Temporal](
      observation: KafkaObservation[F],
      attempted: (String, Option[Int], Option[Throwable]) => F[Unit]
  ) extends KafkaMetrics[F] { self =>
    def producer[K, V](raw: KafkaProducer.WithSettings[F, K, V]): KafkaProducer.WithSettings[F, K, V] =
      new KafkaProducerDelegate[F, K, V](raw) {
        private val client =
          new KafkaProducerClient[F, K, V](raw, records => producerMetrics.produce(records)(raw.produce))
        override def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] = client.produce(records)
        override def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
          client.produceTransactionally(records)
        override def produceAndCommitTransactionally(
            records: TransactionalProducerRecords[F, K, V]
        ): F[ProducerResult[K, V]] =
          client.produceAndCommitTransactionally(records)
        def withSerializers[K2, V2](
            key: KeySerializer[F, K2],
            value: ValueSerializer[F, V2]
        ): KafkaProducer.WithSettings[F, K2, V2] =
          self.producer(raw.withSerializers(key, value))
      }

    def consumer[K, V](raw: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V] =
      InstrumentedKafkaConsumer.create(
        raw,
        new ConsumerMetricExecutor[F](observation, raw.settings.properties.get("group.id")).bind[K, V]
      )

    lazy val producerMetrics: ProducerMetrics[F] =
      ProducerMetrics.create(observation, attempted)

    def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F] =
      ConsumerMetrics.fromExecutor(new ConsumerMetricExecutor[F](observation, groupId))

  }
}
