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

import cats.effect.IO
import fs2.kafka.otel4s.KafkaTelemetryTestSupport
import fs2.kafka.otel4s.internal.{KafkaOperation, OperationLifecycle}
import fs2.kafka.otel4s.metrics.internal.{MessagingMetrics, MetricDimensions}
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.BucketBoundaries
import org.typelevel.otel4s.oteljava.testkit.{AttributesExpectation, OtelJavaTestkit}
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, PointExpectation, PointSetExpectation}
import org.typelevel.otel4s.semconv.{MetricSpec, Requirement}
import org.typelevel.otel4s.semconv.experimental.metrics.MessagingExperimentalMetrics.{
  ClientOperationDuration,
  ClientSentMessages,
  ClientConsumedMessages,
  ProcessDuration
}

final class MessagingMetricSpecSuite extends KafkaTelemetryTestSupport {
  // The generated MetricSpec API does not expose recommended boundaries. Keep this reference
  // independent of MessagingMetrics.durationBoundaries and pinned to the convention:
  // https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/messaging/messaging-metrics.md
  private val recommendedBoundaries =
    BucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10)

  // There is no built-in AttributeSpec expectation. Exact value checks below additionally
  // cover conditional requirements for each scenario; this predicate checks the generated schema.
  private def schema(spec: MetricSpec): AttributesExpectation = {
    val allowed = spec.attributeSpecs.map(_.key).toSet
    val required = spec.attributeSpecs.filter(_.requirement.level == Requirement.Level.Required).map(_.key).toSet
    AttributesExpectation.where(s"typed attributes and required keys from ${spec.name}") { attributes =>
      val keys = attributes.iterator.map(_.key).toSet
      keys.subsetOf(allowed) && required.subsetOf(keys)
    }
  }

  private val operation = ClientOperationDuration.AttributeSpecs
  private val destination = Attributes(operation.messagingDestinationName.key("orders"))

  test("unnamed metrics conform to generated specifications") {
    specifications(MetricDimensions(), Attributes.empty, "success")
  }

  test("named metrics conform to generated specifications") {
    specifications(MetricDimensions(destination = Some("orders")), destination, "success")
  }

  test("failure metrics conform to generated specifications") {
    specifications(MetricDimensions(destination = Some("orders")), destination, "error")
  }

  test("canceled metrics conform to generated specifications") {
    specifications(MetricDimensions(destination = Some("orders")), destination, "cancel")
  }

  test("partition dimensions conform to generated specifications") {
    specifications(
      MetricDimensions(destination = Some("orders"), partition = Some("0")),
      destination + operation.messagingDestinationPartitionId.key("0"),
      "success"
    )
  }

  test("templates suppress concrete destinations and partitions in generated specifications") {
    specifications(
      MetricDimensions(
        destination = Some("orders"),
        destinationTemplate = Some("orders-{tenant}"),
        partition = Some("0")
      ),
      Attributes(operation.messagingDestinationTemplate.key("orders-{tenant}")),
      "success"
    )
  }

  private def specifications(projected: MetricDimensions, dimensions: Attributes, outcome: String): IO[Unit] = {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      val failure = new IllegalStateException("business failure")
      val work: IO[Unit] = outcome match {
        case "error"  => IO.raiseError(failure)
        case "cancel" => IO.canceled
        case _        => IO.unit
      }
      for {
        meter <- kit.meterProvider.get("fs2.kafka")
        metrics <- MessagingMetrics.create(meter)
        commonDimensions = projected.copy(serverAddress = Some("kafka.internal"), serverPort = Some(9092))
        consumerDimensions = commonDimensions.copy(consumerGroup = Some("workers"))
        _ <- metrics.delivered(consumerDimensions, 1)
        process <- OperationLifecycle
          .run(metrics.observer[Unit](KafkaOperation.Process, _ => Some(consumerDimensions)))(work)
          .attempt
          .start
        _ <- process.join
        commit <- OperationLifecycle
          .run(metrics.observer[Unit](KafkaOperation.Commit, _ => Some(consumerDimensions)))(work)
          .attempt
          .start
        _ <- commit.join
        await <- OperationLifecycle.deferred(metrics.observer[Unit](KafkaOperation.Send, _ => Some(commonDimensions)))(
          metrics.submitted(commonDimensions, 1).as(work)
        )
        send <- await.attempt.start
        _ <- send.join
        _ <- if (outcome == "error") metrics.sent(commonDimensions, Some(failure)) else IO.unit
        data <- kit.collectMetrics
      } yield {
        val common = dimensions ++ Attributes(
          operation.messagingSystemName.key("kafka"),
          operation.serverAddress.key("kafka.internal"),
          operation.serverPort.key(9092L)
        )
        val group = operation.messagingConsumerGroupName.key("workers")
        val error = outcome match {
          case "error"  => Attributes(operation.errorType.key("java.lang.IllegalStateException"))
          case "cancel" => Attributes(operation.errorType.key("canceled"))
          case _        => Attributes.empty
        }
        val sent = common + ClientSentMessages.AttributeSpecs.messagingOperationName.key("send")
        val sentPoints = PointSetExpectation
          .exactly(
            PointExpectation.numeric(1L).attributesExact(sent),
            (if (outcome == "error")
               List(
                 PointExpectation
                   .numeric(1L)
                   .attributesExact(
                     sent + ClientSentMessages.AttributeSpecs.errorType.key("java.lang.IllegalStateException")
                   )
               )
             else Nil): _*
          )
          .and(PointSetExpectation.forall(PointExpectation.numeric(1L).attributes(schema(ClientSentMessages))))

        assertMetrics(
          data,
          MetricExpectation
            .histogram(ClientOperationDuration.name)
            .unit(ClientOperationDuration.unit)
            .points(
              PointSetExpectation
                .exactly(
                  PointExpectation.histogram
                    .count(1)
                    .boundaries(recommendedBoundaries)
                    .attributesExact(
                      common ++ error ++ Attributes(
                        operation.messagingOperationName.key("send"),
                        operation.messagingOperationType.key("send")
                      )
                    ),
                  PointExpectation.histogram
                    .count(1)
                    .boundaries(recommendedBoundaries)
                    .attributesExact(
                      common ++ error ++ Attributes(
                        group,
                        operation.messagingOperationName.key("commit"),
                        operation.messagingOperationType.key("settle")
                      )
                    )
                )
                .and(
                  PointSetExpectation.forall(PointExpectation.histogram.attributes(schema(ClientOperationDuration)))
                )
            ),
          MetricExpectation
            .histogram(ProcessDuration.name)
            .unit(ProcessDuration.unit)
            .points(
              PointSetExpectation
                .exactly(
                  PointExpectation.histogram
                    .count(1)
                    .boundaries(recommendedBoundaries)
                    .attributesExact(
                      common ++ error ++ Attributes(
                        group,
                        ProcessDuration.AttributeSpecs.messagingOperationName.key("process")
                      )
                    )
                )
                .and(PointSetExpectation.forall(PointExpectation.histogram.attributes(schema(ProcessDuration))))
            ),
          MetricExpectation
            .sum[Long](ClientConsumedMessages.name)
            .unit(ClientConsumedMessages.unit)
            .where("delivery counter must be monotonic")(_.getLongSumData.isMonotonic)
            .points(
              PointSetExpectation
                .exactly(
                  PointExpectation
                    .numeric(1L)
                    .attributesExact(
                      common ++ Attributes(
                        group,
                        ClientConsumedMessages.AttributeSpecs.messagingOperationName.key("poll")
                      )
                    )
                )
                .and(
                  PointSetExpectation
                    .forall(PointExpectation.numeric(1L).attributes(schema(ClientConsumedMessages)))
                )
            ),
          MetricExpectation
            .sum[Long](ClientSentMessages.name)
            .unit(ClientSentMessages.unit)
            .where("sent counter must be monotonic")(_.getLongSumData.isMonotonic)
            .points(sentPoints)
        )
      }
    }
  }
}
