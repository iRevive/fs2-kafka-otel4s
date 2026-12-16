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

package fs2.kafka.otel4s.metrics.internal

import cats.Applicative
import cats.arrow.FunctionK
import cats.effect.kernel.{MonadCancelThrow, Resource}
import cats.syntax.all._
import fs2.kafka.otel4s.internal.{
  ObservedOperation,
  OperationObserver,
  OperationStart,
  KafkaOperation,
  OperationOutcome,
  OperationCompletion
}
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.metrics.{BucketBoundaries, Counter, Histogram, Meter}

/** Only approved, bounded dimensions enter metrics. Callers must establish low cardinality for concrete destinations.
  * Templates take precedence over concrete names. Partition IDs are meaningful only with a concrete destination. No
  * message keys, offsets, client IDs, batch sizes or arbitrary trace attributes are copied into metric labels.
  */
private[otel4s] final case class MetricDimensions(
    destination: Option[String] = None,
    destinationTemplate: Option[String] = None,
    partition: Option[String] = None,
    consumerGroup: Option[String] = None,
    serverAddress: Option[String] = None,
    serverPort: Option[Int] = None
)

/** Semconv v1.45.0 instruments. These internal observers are independent of tracing and Kafka client wrappers. Logical
  * send observations produce a batch duration only. Per-record attempted sends and delivery counts are separate
  * explicit events: neither processing nor committing invents a delivery or send count.
  */
private[otel4s] final class MessagingMetrics[F[_]: MonadCancelThrow] private (
    operationDuration: Histogram[F, Double],
    processDuration: Histogram[F, Double],
    sentMessages: Counter[F, Long],
    consumedMessages: Counter[F, Long],
    reportError: Throwable => F[Unit]
) {
  import MessagingMetrics._

  // Select dimensions at completion so acknowledged metadata is available. Projection and recording share the same
  // error boundary; a failed projection skips the measurement without changing the business outcome.
  def observer[A](
      operation: KafkaOperation,
      dimensions: OperationCompletion[A] => MetricDimensions
  ): OperationObserver[F, A] =
    new OperationObserver[F, A] {
      def start(time: OperationStart): F[ObservedOperation[F, A]] =
        Applicative[F].pure(
          ObservedOperation(
            FunctionK.id[F],
            completion =>
              operation match {
                case KafkaOperation.Process =>
                  record(processDuration, "process", None, dimensions, completion)
                case KafkaOperation.Send =>
                  record(operationDuration, "send", Some("send"), dimensions, completion)
                case KafkaOperation.Commit =>
                  record(operationDuration, "commit", Some("settle"), dimensions, completion)
                case KafkaOperation.Receive => Applicative[F].unit // Delivery is a count, not a poll duration.
              }
          )
        )
    }

  private def record[A](
      histogram: Histogram[F, Double],
      operation: String,
      operationType: Option[String],
      dimensions: OperationCompletion[A] => MetricDimensions,
      completion: OperationCompletion[A]
  ): F[Unit] = safely {
    val base = attributes(operation, dimensions(completion)) ++
      operationType.fold(Attributes.empty)(value => Attributes(Attribute("messaging.operation.type", value)))
    histogram.record(completion.time.elapsed.toNanos.toDouble / 1e9, base ++ outcomeAttributes(completion.outcome))
  }

  /** Call once per delivery at the chosen application boundary, before processing. Empty deliveries emit nothing. */
  def delivered(dimensions: => MetricDimensions, count: Long): F[Unit] =
    if (count > 0) safely(consumedMessages.add(count, attributes("poll", dimensions)))
    else Applicative[F].unit

  /** Call once per observed record attempt after its actual callback/synchronous outcome is known. A logical batch
    * failure or canceled await does not provide this information. Created-but-unsubmitted records never call here.
    */
  def sent(dimensions: => MetricDimensions, error: Option[Throwable]): F[Unit] =
    safely(sentMessages.inc(attributes("send", dimensions) ++ error.fold(Attributes.empty)(errorAttributes)))

  /** Successful submission establishes attempts, without waiting for per-record broker outcomes. */
  def submitted(dimensions: => MetricDimensions, count: Long): F[Unit] =
    safely(sentMessages.add(count, attributes("send", dimensions)))

  // Do not retry: a failed measurement effect may have recorded before failing. Diagnostics cannot replace business
  // outcomes or recursively report through the failing instrument. Factory/acquisition failures remain visible.
  private def safely(fa: => F[Unit]): F[Unit] =
    Applicative[F].unit
      .flatMap(_ => fa)
      .handleErrorWith(error => Applicative[F].unit.flatMap(_ => reportError(error)).attempt.void)
}

private[otel4s] object MessagingMetrics {
  val durationBoundaries: BucketBoundaries =
    BucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10)

  /** Build each instrument once per metrics handle, with an explicit, application-owned diagnostic sink. */
  def create[F[_]: MonadCancelThrow](
      meter: Meter.Synchronous[F],
      reportError: Throwable => F[Unit]
  ): F[MessagingMetrics[F]] = {
    def histogram(name: String, description: String): F[Histogram[F, Double]] =
      meter
        .histogram[Double](name)
        .withUnit("s")
        .withDescription(description)
        .withExplicitBucketBoundaries(durationBoundaries)
        .create

    for {
      operation <- histogram(
        "messaging.client.operation.duration",
        "Duration of messaging operation initiated by a producer or consumer client."
      )
      process <- histogram("messaging.process.duration", "Duration of processing operation.")
      sent <- meter
        .counter[Long]("messaging.client.sent.messages")
        .withUnit("{message}")
        .withDescription("Number of messages producer attempted to send to the broker.")
        .create
      consumed <- meter
        .counter[Long]("messaging.client.consumed.messages")
        .withUnit("{message}")
        .withDescription("Number of messages that were delivered to the application.")
        .create
    } yield new MessagingMetrics(operation, process, sent, consumed, reportError)
  }

  private def attributes(operation: String, dimensions: MetricDimensions): Attributes = {
    val builder = Attributes.newBuilder
      .addOne(Attribute("messaging.system.name", "kafka"))
      .addOne(Attribute("messaging.operation.name", operation))
    def string(name: String, value: Option[String]): Unit = value.foreach(v => builder.addOne(Attribute(name, v)))
    if (dimensions.destinationTemplate.nonEmpty)
      string("messaging.destination.template", dimensions.destinationTemplate)
    else {
      string("messaging.destination.name", dimensions.destination)
      if (dimensions.destination.nonEmpty) string("messaging.destination.partition.id", dimensions.partition)
    }
    string("messaging.consumer.group.name", dimensions.consumerGroup)
    string("server.address", dimensions.serverAddress)
    if (dimensions.serverAddress.nonEmpty)
      dimensions.serverPort.foreach(port => builder.addOne(Attribute("server.port", port.toLong)))
    builder.result()
  }

  private def errorAttributes(error: Throwable): Attributes =
    Attributes(Attribute("error.type", OperationOutcome.failureType(error)))

  private def outcomeAttributes(outcome: Resource.ExitCase): Attributes =
    OperationOutcome.errorType(outcome).fold(Attributes.empty)(value => Attributes(Attribute("error.type", value)))
}
