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
import fs2.Chunk
import fs2.kafka._
import fs2.kafka.otel4s.InstrumentedKafkaConsumer
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.metrics.internal.{MessagingMetrics, MetricDimensionPolicy}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.typelevel.otel4s.metrics.MeterProvider

/** Metrics-only operation instrumentation. It requires no tracer, context manager, or KafkaMessageKey instance.
  * Handler/commit effects are evaluated once per invocation. Send duration retains fs2-kafka's two-stage await
  * contract. Sent counts record successful outer submissions; partial failed/canceled submissions are omitted.
  */
sealed trait KafkaMetrics[F[_]] {

  /** Binds metrics to an original raw producer without tracing capabilities or key rendering. Binding a known
    * library-instrumented producer again is rejected. Serializer rebinding retains this metrics policy.
    */
  def producer[K, V](raw: KafkaProducer.WithSettings[F, K, V]): KafkaProducer.WithSettings[F, K, V]

  /** Binds managed delivery, processing and commits to a consumer without tracing capabilities. */
  def consumer[K, V](raw: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V]

  /** Low-level producer operations. Broker and destination policies come from this factory's configuration. */
  def producerMetrics: ProducerMetrics[F]

  /** Low-level consumer operations bound to the group that produced the records and offsets. */
  def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F]

  private[otel4s] def observesConsumer(operation: KafkaOperation): Boolean

  private[otel4s] def observation: KafkaObservation[F]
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
  sealed trait Config[F[_]] {
    private[otel4s] def reportError: Throwable => F[Unit]
    private[otel4s] def processEnabled: Boolean
    private[otel4s] def sendEnabled: Boolean
    private[otel4s] def commitEnabled: Boolean
    private[otel4s] def deliveryEnabled: Boolean
    private[otel4s] def attemptsEnabled: Boolean
    private[otel4s] def partitionIdsEnabled: Boolean
    private[otel4s] def destination: String => Option[Destination]
    private[otel4s] def serverAddress: Option[String]
    private[otel4s] def serverPort: Option[Int]

    /** Replaces the diagnostic sink for contained metric recording failures. Use a bounded sink independent of these
      * instruments. Reporting failures are contained too; instrument acquisition failures remain visible.
      */
    def withErrorReporter(reportError: Throwable => F[Unit]): Config[F]
    def withoutProcessing: Config[F]

    /** Disables logical send duration recording; sent counts are controlled separately by [[withoutSentCounts]]. */
    def withoutSends: Config[F]
    def withoutCommits: Config[F]
    def withoutDeliveryCounts: Config[F]
    def withoutSentCounts: Config[F]
    def withDestinationMapping(mapping: String => Option[Destination]): Config[F]
    def withDestinationNames(topics: Set[String]): Config[F] =
      withDestinationMapping(topic => Option.when(topics(topic))(Destination.Name(topic)))

    /** Includes uniquely known partition IDs alongside concrete destination names when enabled. Disabled by default;
      * unnamed destinations and destination templates never include partition IDs.
      */
    def withPartitionIds(enabled: Boolean): Config[F]
    def withServerAddress(address: String, port: Option[Int]): Config[F]
  }
  object Config {

    /** Enables the default metric policies with an application-owned, effectful diagnostic sink. */
    def default[F[_]](reportError: Throwable => F[Unit]): Config[F] =
      Impl(true, true, true, true, true, false, _ => None, None, None, reportError)
    private final case class Impl[F[_]](
        processEnabled: Boolean,
        sendEnabled: Boolean,
        commitEnabled: Boolean,
        deliveryEnabled: Boolean,
        attemptsEnabled: Boolean,
        partitionIdsEnabled: Boolean,
        destination: String => Option[Destination],
        serverAddress: Option[String],
        serverPort: Option[Int],
        reportError: Throwable => F[Unit]
    ) extends Config[F] {
      def withErrorReporter(reportError: Throwable => F[Unit]): Config[F] = copy(reportError = reportError)
      def withoutProcessing: Config[F] = copy(processEnabled = false)
      def withoutSends: Config[F] = copy(sendEnabled = false)
      def withoutCommits: Config[F] = copy(commitEnabled = false)
      def withoutDeliveryCounts: Config[F] = copy(deliveryEnabled = false)
      def withoutSentCounts: Config[F] = copy(attemptsEnabled = false)
      def withDestinationMapping(mapping: String => Option[Destination]): Config[F] = copy(destination = mapping)
      def withPartitionIds(enabled: Boolean): Config[F] = copy(partitionIdsEnabled = enabled)
      def withServerAddress(address: String, port: Option[Int]): Config[F] =
        copy(serverAddress = Some(address), serverPort = port)
    }
  }

  def create[F[_]: Temporal: MeterProvider](
      config: Config[F]
  ): F[KafkaMetrics[F]] =
    MeterProvider[F]
      .meter("fs2.kafka")
      .withVersion(BuildInfo.version)
      .get
      .flatMap(meter => MessagingMetrics.create(meter, config.reportError))
      .map(new Impl[F](_, config))

  def resource[F[_]: Temporal: MeterProvider](
      config: Config[F]
  ): Resource[F, KafkaMetrics[F]] =
    Resource.eval(create(config))

  private final class Impl[F[_]: Temporal](
      metrics: MessagingMetrics[F],
      config: Config[F]
  ) extends KafkaMetrics[F] {
    private val dimensionPolicy = new MetricDimensionPolicy(config)

    def producer[K, V](raw: KafkaProducer.WithSettings[F, K, V]): KafkaProducer.WithSettings[F, K, V] =
      new KafkaProducerDelegate[F, K, V](raw) with KafkaProducerBinding {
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
          Impl.this.producer(raw.withSerializers(key, value))
      }

    def consumer[K, V](raw: KafkaConsumer[F, K, V]): InstrumentedKafkaConsumer[F, K, V] = {
      val operations = consumerMetrics(raw.settings.properties.get("group.id"))
      InstrumentedKafkaConsumer.create(
        raw,
        new KafkaConsumerOperations[F, K, V] {
          def process[A](record: ConsumerRecord[K, V])(fa: F[A]): F[A] = operations.process(record)(fa)
          def processBatch[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
            operations.processBatch(records)(fa)
          def receive[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] = operations.receive(records)(fa)
          def commit[A](records: Chunk[ConsumerRecord[K, V]])(fa: F[A]): F[A] =
            operations.commit(records)(fa)
          def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata])(fa: F[A]): F[A] =
            operations.commitOffsets(offsets)(fa)
        }
      )
    }

    def observesConsumer(operation: KafkaOperation): Boolean = operation match {
      case KafkaOperation.Receive => config.deliveryEnabled
      case _                      => observation.enabled(operation)
    }

    val observation: KafkaObservation[F] = new KafkaObservation[F] {
      def enabled(operation: KafkaOperation): Boolean = operation match {
        case KafkaOperation.Process => config.processEnabled
        case KafkaOperation.Send    => config.sendEnabled
        case KafkaOperation.Commit  => config.commitEnabled
        case KafkaOperation.Receive => false // Delivery events are not poll-duration measurements.
      }
      def observer[A](
          operation: KafkaOperation,
          metadata: => KafkaOperationMetadata,
          resultMetadata: A => KafkaOperationMetadata
      ): OperationObserver[F, A] =
        if (!enabled(operation)) KafkaObservation.noop[F].observer[A](operation, metadata, resultMetadata)
        else
          metrics.observer[A](
            operation,
            completion => dimensionPolicy.project(completion.result.fold(metadata)(resultMetadata))
          )
      def delivered(counts: => Map[KafkaDestination, Long], group: Option[String]): F[Unit] =
        if (!config.deliveryEnabled) Temporal[F].unit
        else
          counts.toList.traverse_ { case (destination, count) =>
            metrics.delivered(dimensionPolicy.project(KafkaOperationMetadata(Set(destination), group)), count)
          }
      def submitted(counts: => Map[KafkaDestination, Long]): F[Unit] =
        if (!config.attemptsEnabled) Temporal[F].unit
        else
          counts.toList.traverse_ { case (destination, count) =>
            metrics.submitted(dimensionPolicy.project(KafkaOperationMetadata(Set(destination))), count)
          }
    }

    lazy val producerMetrics: ProducerMetrics[F] = ProducerMetrics.create(observation, recordSendAttempt)
    def consumerMetrics(groupId: Option[String]): ConsumerMetrics[F] = ConsumerMetrics.create(observation, groupId)

    private def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      if (!config.attemptsEnabled) Temporal[F].unit
      else
        metrics.sent(
          dimensionPolicy.project(KafkaOperationMetadata(Set(KafkaDestination(topic, partition.map(_.toString))))),
          error
        )
  }
}
