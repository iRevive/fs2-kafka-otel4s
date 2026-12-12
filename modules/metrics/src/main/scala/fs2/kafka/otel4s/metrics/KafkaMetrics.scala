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

import cats.effect.{Clock, Concurrent, Resource}
import cats.syntax.all._
import fs2.Chunk
import fs2.kafka.{ConsumerRecord, ProducerRecords, ProducerResult}
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.metrics.internal.{MessagingMetrics, MessagingOperation, MetricDimensions}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.typelevel.otel4s.metrics.MeterProvider

/** Metrics-only operation instrumentation. It requires no tracer, context manager, or KafkaMessageKey instance.
  * Handler/commit effects are evaluated once per invocation. Send duration retains fs2-kafka's two-stage await
  * contract; per-record attempted-send counting requires explicit observation at the actual send boundary.
  */
sealed trait KafkaMetrics[F[_]] {
  def process[K, V, A](record: ConsumerRecord[K, V], groupId: Option[String])(fa: F[A]): F[A]
  def processBatch[K, V, A](records: Chunk[ConsumerRecord[K, V]], groupId: Option[String])(fa: F[A]): F[A]
  def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata], groupId: Option[String])(fa: F[A]): F[A]
  def receive[K, V, A](records: Chunk[ConsumerRecord[K, V]], groupId: Option[String])(fa: F[A]): F[A]
  def produce[K, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

  /** Records one actual per-record send attempt, after callback or synchronous send failure determines its outcome. Do
    * not call for merely created records, serialization failures before send, or aggregate batch outcomes.
    */
  def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit]

  private[otel4s] def observation: KafkaObservation[F]
}

object KafkaMetrics {
  sealed trait Destination
  object Destination {
    final case class Name(value: String) extends Destination
    final case class Template(value: String) extends Destination
  }

  /** Controls metrics independently of span configuration. Concrete topic names are omitted by default; opt into known
    * bounded names or provide a low-cardinality template mapping. No arbitrary span attributes are accepted.
    */
  sealed trait Config {
    private[otel4s] def processEnabled: Boolean
    private[otel4s] def sendEnabled: Boolean
    private[otel4s] def commitEnabled: Boolean
    private[otel4s] def deliveryEnabled: Boolean
    private[otel4s] def attemptsEnabled: Boolean
    private[otel4s] def destination: String => Option[Destination]
    private[otel4s] def serverAddress: Option[String]
    private[otel4s] def serverPort: Option[Int]
    def withoutProcessing: Config
    def withoutSends: Config
    def withoutCommits: Config
    def withoutDeliveryCounts: Config
    def withoutSentCounts: Config
    def withDestinationMapping(mapping: String => Option[Destination]): Config
    def withDestinationNames(topics: Set[String]): Config =
      withDestinationMapping(topic => Option.when(topics(topic))(Destination.Name(topic)))
    def withServerAddress(address: String, port: Option[Int]): Config
  }
  object Config {
    val default: Config = Impl(true, true, true, true, true, _ => None, None, None)
    private final case class Impl(
        processEnabled: Boolean,
        sendEnabled: Boolean,
        commitEnabled: Boolean,
        deliveryEnabled: Boolean,
        attemptsEnabled: Boolean,
        destination: String => Option[Destination],
        serverAddress: Option[String],
        serverPort: Option[Int]
    ) extends Config {
      def withoutProcessing: Config = copy(processEnabled = false)
      def withoutSends: Config = copy(sendEnabled = false)
      def withoutCommits: Config = copy(commitEnabled = false)
      def withoutDeliveryCounts: Config = copy(deliveryEnabled = false)
      def withoutSentCounts: Config = copy(attemptsEnabled = false)
      def withDestinationMapping(mapping: String => Option[Destination]): Config = copy(destination = mapping)
      def withServerAddress(address: String, port: Option[Int]): Config =
        copy(serverAddress = Some(address), serverPort = port)
    }
  }

  def create[F[_]: Concurrent: Clock: MeterProvider](
      config: Config,
      reportError: Throwable => F[Unit]
  ): F[KafkaMetrics[F]] =
    MeterProvider[F]
      .meter("fs2.kafka")
      .withVersion(BuildInfo.version)
      .get
      .flatMap(meter => MessagingMetrics.create(meter, reportError))
      .map(new Impl[F](_, config, reportError))

  def resource[F[_]: Concurrent: Clock: MeterProvider](
      config: Config,
      reportError: Throwable => F[Unit]
  ): Resource[F, KafkaMetrics[F]] =
    Resource.eval(create(config, reportError))

  private final class Impl[F[_]: Concurrent: Clock](
      metrics: MessagingMetrics[F],
      config: Config,
      reportError: Throwable => F[Unit]
  ) extends KafkaMetrics[F] {
    private def dimensions(metadata: KafkaOperationMetadata): MetricDimensions = {
      val topics = metadata.destinations.map(_.topic)
      val destination = if (topics.size == 1) config.destination(topics.head) else None
      val partitions = metadata.destinations.flatMap(_.partition)
      MetricDimensions(
        destination = destination.collect { case Destination.Name(value) => value },
        destinationTemplate = destination.collect { case Destination.Template(value) => value },
        partition = Option.when(
          topics.size == 1 && partitions.size == 1 && metadata.destinations.forall(_.partition.nonEmpty)
        )(partitions.head),
        consumerGroup = metadata.group,
        serverAddress = config.serverAddress,
        serverPort = config.serverPort
      )
    }

    val observation: KafkaObservation[F] = new KafkaObservation[F] {
      def enabled(operation: KafkaOperation): Boolean = operation match {
        case KafkaOperation.Process => config.processEnabled
        case KafkaOperation.Send    => config.sendEnabled
        case KafkaOperation.Commit  => config.commitEnabled
        case KafkaOperation.Receive => false // Delivery events are not poll-duration measurements.
      }
      def observer[A](operation: KafkaOperation, metadata: KafkaOperationMetadata): OperationObserver[F, A] =
        if (!enabled(operation)) KafkaObservation.noop[F].observer[A](operation, metadata)
        else
          new OperationObserver[F, A] {
            def start(time: OperationStart): Resource[F, ObservedOperation[F, A]] =
              Resource.eval(project(metadata)).flatMap {
                case Some(dimensions) if enabled(operation) =>
                  metrics
                    .observer[A](
                      operation match {
                        case KafkaOperation.Process => MessagingOperation.Process
                        case KafkaOperation.Send    => MessagingOperation.Send
                        case _                      => MessagingOperation.Commit
                      },
                      dimensions
                    )
                    .start(time)
                case _ => KafkaObservation.noop[F].observer[A](operation, metadata).start(time)
              }
          }
      def delivered(counts: Map[KafkaDestination, Long], group: Option[String]): F[Unit] =
        if (!config.deliveryEnabled) Concurrent[F].unit
        else
          counts.toList.traverse_ { case (destination, count) =>
            project(KafkaOperationMetadata(Set(destination), group)).flatMap(_.traverse_(metrics.delivered(_, count)))
          }
    }

    private def project(metadata: KafkaOperationMetadata): F[Option[MetricDimensions]] =
      Concurrent[F].unit
        .flatMap(_ => Either.catchNonFatal(dimensions(metadata)).liftTo[F])
        .map(Option(_))
        .handleErrorWith(error => Concurrent[F].unit.flatMap(_ => reportError(error)).attempt.as(None))

    private def run[A](operation: KafkaOperation, metadata: KafkaOperationMetadata)(fa: F[A]): F[A] =
      if (!observation.enabled(operation)) fa
      else OperationLifecycle.run(OperationObserver.resource(observation.observer[A](operation, metadata)))(fa)
    def process[K, V, A](record: ConsumerRecord[K, V], groupId: Option[String])(fa: F[A]): F[A] =
      processBatch(Chunk.singleton(record), groupId)(fa)
    def processBatch[K, V, A](records: Chunk[ConsumerRecord[K, V]], groupId: Option[String])(fa: F[A]): F[A] =
      if (records.isEmpty) fa else run(KafkaOperation.Process, KafkaRecordMetadata.consumer(records, groupId))(fa)
    def commitOffsets[A](offsets: Map[TopicPartition, OffsetAndMetadata], groupId: Option[String])(fa: F[A]): F[A] =
      if (offsets.isEmpty) fa else run(KafkaOperation.Commit, KafkaRecordMetadata.offsets(offsets, groupId))(fa)
    def receive[K, V, A](records: Chunk[ConsumerRecord[K, V]], groupId: Option[String])(fa: F[A]): F[A] =
      observation.delivered(KafkaRecordMetadata.deliveries(records), groupId) *> fa
    def produce[K, V](
        records: ProducerRecords[K, V]
    )(send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]): F[F[ProducerResult[K, V]]] =
      if (records.isEmpty || !observation.enabled(KafkaOperation.Send)) send(records)
      else
        OperationLifecycle.deferred(
          OperationObserver.resource(
            observation.observer[ProducerResult[K, V]](KafkaOperation.Send, KafkaRecordMetadata.producer(records))
          )
        )(send(records))
    def recordSendAttempt(topic: String, partition: Option[Int], error: Option[Throwable]): F[Unit] =
      if (!config.attemptsEnabled) Concurrent[F].unit
      else
        project(KafkaOperationMetadata(Set(KafkaDestination(topic, partition.map(_.toString)))))
          .flatMap(_.traverse_(metrics.sent(_, error)))
  }
}
