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
package internal

import scala.concurrent.duration.FiniteDuration

import cats.effect.{Resource, Temporal}
import cats.effect.syntax.monadCancel._
import cats.syntax.all._
import org.typelevel.otel4s.metrics.{BucketBoundaries, Counter, Histogram, Meter}
import org.typelevel.otel4s.semconv.attributes.ErrorAttributes
import org.typelevel.otel4s.{Attribute, AttributeKey, Attributes}

/** Semantic-convention messaging instruments.
  *
  * Attribute keys are copied from the incubating semantic conventions, which are not a runtime dependency.
  */
private[otel4s] final class Instruments[F[_]: Temporal](
    operationDuration: Histogram[F, Double],
    sentMessages: Counter[F, Long],
    consumedMessages: Counter[F, Long],
    processDuration: Histogram[F, Double],
    constAttributes: Attributes
) {

  import Instruments._

  /** Measures `fa` as a client operation of the given type. */
  def operation[A](operationName: String, operationType: String, attributes: Attributes)(fa: F[A]): F[A] =
    timed(fa)((duration, outcome) =>
      operationDuration.record(
        seconds(duration),
        withOutcome(
          base(attributes) + Attribute(Keys.OperationName, operationName) +
            Attribute(Keys.OperationType, operationType),
          outcome
        )
      )
    )

  /** Records a client operation measured by the caller. */
  def recordOperation(
      operationName: String,
      operationType: String,
      attributes: Attributes,
      duration: FiniteDuration,
      outcome: Resource.ExitCase
  ): F[Unit] =
    operationDuration.record(
      seconds(duration),
      withOutcome(
        base(attributes) + Attribute(Keys.OperationName, operationName) +
          Attribute(Keys.OperationType, operationType),
        outcome
      )
    )

  def process[A](attributes: Attributes)(fa: F[A]): F[A] =
    timed(fa)((duration, outcome) =>
      processDuration.record(
        seconds(duration),
        withOutcome(base(attributes) + Attribute(Keys.OperationName, Operations.Process), outcome)
      )
    )

  def sent(count: Long, attributes: Attributes, outcome: Resource.ExitCase): F[Unit] =
    sentMessages.add(
      count,
      withOutcome(base(attributes) + Attribute(Keys.OperationName, Operations.Send), outcome)
    )

  def consumed(count: Long, attributes: Attributes): F[Unit] =
    consumedMessages.add(count, base(attributes) + Attribute(Keys.OperationName, Operations.Poll))

  private def base(attributes: Attributes): Attributes =
    Attributes(Const.MessagingSystem) ++ attributes ++ constAttributes

  private def timed[A](fa: F[A])(record: (FiniteDuration, Resource.ExitCase) => F[Unit]): F[A] =
    Temporal[F].monotonic.flatMap { start =>
      fa.guaranteeCase { outcome =>
        Temporal[F].monotonic.flatMap(end => record(end - start, toExitCase(outcome)))
      }
    }

}

private[otel4s] object Instruments {

  object Const {
    val MessagingSystem: Attribute[String] = Attribute("messaging.system.name", "kafka")
  }

  object Keys {
    val DestinationName: AttributeKey[String] = AttributeKey("messaging.destination.name")
    val DestinationPartitionId: AttributeKey[String] = AttributeKey("messaging.destination.partition.id")
    val OperationName: AttributeKey[String] = AttributeKey("messaging.operation.name")
    val OperationType: AttributeKey[String] = AttributeKey("messaging.operation.type")
    val ConsumerGroupName: AttributeKey[String] = AttributeKey("messaging.consumer.group.name")
  }

  object Operations {
    val Send = "send"
    val Poll = "poll"
    val Process = "process"
    val Commit = "commit"
  }

  object OperationTypes {
    val Send = "send"
    val Settle = "settle"
  }

  /** Bucket boundaries advised by the messaging semantic conventions for duration histograms. */
  val DurationBoundaries: BucketBoundaries =
    BucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)

  def create[F[_]: Temporal: Meter](constAttributes: Attributes): F[Instruments[F]] =
    for {
      operationDuration <- Meter[F]
        .histogram[Double]("messaging.client.operation.duration")
        .withUnit("s")
        .withDescription("Duration of messaging operation initiated by a producer or consumer client.")
        .withExplicitBucketBoundaries(DurationBoundaries)
        .create
      sent <- Meter[F]
        .counter[Long]("messaging.client.sent.messages")
        .withUnit("{message}")
        .withDescription("Number of messages producer attempted to send to the broker.")
        .create
      consumed <- Meter[F]
        .counter[Long]("messaging.client.consumed.messages")
        .withUnit("{message}")
        .withDescription("Number of messages that were delivered to the application.")
        .create
      process <- Meter[F]
        .histogram[Double]("messaging.process.duration")
        .withUnit("s")
        .withDescription("Duration of processing operation.")
        .withExplicitBucketBoundaries(DurationBoundaries)
        .create
    } yield new Instruments[F](operationDuration, sent, consumed, process, constAttributes)

  /** Destination attributes: the topic and partition are set only when a single one applies. */
  def destination(topics: Iterable[String], partitions: Iterable[Int]): Attributes = {
    val builder = Attributes.newBuilder
    single(topics).foreach(topic => builder += Attribute(Keys.DestinationName, topic))
    if (topics.iterator.distinct.size == 1)
      single(partitions).foreach(partition => builder += Attribute(Keys.DestinationPartitionId, partition.toString))
    builder.result()
  }

  def consumerGroup(groupId: Option[String]): Attributes =
    Attributes.empty ++ groupId.filter(_.nonEmpty).map(Attribute(Keys.ConsumerGroupName, _))

  def withOutcome(attributes: Attributes, outcome: Resource.ExitCase): Attributes =
    outcome match {
      case Resource.ExitCase.Succeeded  => attributes
      case Resource.ExitCase.Errored(e) => attributes + ErrorAttributes.ErrorType(errorType(e))
      case Resource.ExitCase.Canceled   => attributes + ErrorAttributes.ErrorType("canceled")
    }

  def errorType(e: Throwable): String =
    Option(e.getClass.getCanonicalName).getOrElse(e.getClass.getName)

  def toExitCase[F[_], A](outcome: cats.effect.Outcome[F, Throwable, A]): Resource.ExitCase =
    outcome match {
      case cats.effect.Outcome.Succeeded(_) => Resource.ExitCase.Succeeded
      case cats.effect.Outcome.Errored(e)   => Resource.ExitCase.Errored(e)
      case cats.effect.Outcome.Canceled()   => Resource.ExitCase.Canceled
    }

  private def seconds(duration: FiniteDuration): Double =
    duration.toNanos / 1e9

  private def single[A](values: Iterable[A]): Option[A] = {
    val distinct = values.iterator.distinct.take(2).toList
    distinct match {
      case value :: Nil => Some(value)
      case _            => None
    }
  }

}
