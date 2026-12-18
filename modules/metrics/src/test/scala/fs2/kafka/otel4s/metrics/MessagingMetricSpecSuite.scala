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
import fs2.Chunk
import fs2.kafka._
import munit.CatsEffectSuite
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.{BucketBoundaries, MeterProvider}
import org.typelevel.otel4s.oteljava.testkit.{AttributesExpectation, OtelJavaTestkit}
import org.typelevel.otel4s.oteljava.testkit.metrics.{
  MetricExpectation,
  MetricExpectations,
  PointExpectation,
  PointSetExpectation
}
import org.typelevel.otel4s.semconv.{MetricSpec, Requirement}
import org.typelevel.otel4s.semconv.experimental.metrics.MessagingExperimentalMetrics.{
  ClientOperationDuration,
  ClientSentMessages,
  ClientConsumedMessages,
  ProcessDuration
}

final class MessagingMetricSpecSuite extends CatsEffectSuite {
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
  private val named = KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withDestinationNames(Set("orders"))
  private val destination = Attributes(operation.messagingDestinationName.key("orders"))

  for {
    (policy, config, dimensions) <- List(
      ("unnamed", KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withPartitionIds(true), Attributes.empty),
      ("named", named, destination),
      ("partition", named.withPartitionIds(true), destination + operation.messagingDestinationPartitionId.key("0")),
      (
        "template",
        KafkaMetrics.Config
          .default[IO](IO.raiseError[Unit](_))
          .withPartitionIds(true)
          .withDestinationMapping(_ => Some(KafkaMetrics.Destination.Template("orders-{tenant}"))),
        Attributes(operation.messagingDestinationTemplate.key("orders-{tenant}"))
      )
    )
    outcome <- List("success", "error", "cancel")
  } {
    test(s"generated metric specifications: $policy / $outcome") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        val failure = new IllegalStateException("business failure")
        val work: IO[Unit] = outcome match {
          case "error"  => IO.raiseError(failure)
          case "cancel" => IO.canceled
          case _        => IO.unit
        }
        for {
          metrics <- KafkaMetrics
            .create[IO](config.withServerAddress("kafka.internal", Some(9092)))
          consumer = metrics.consumerMetrics(Some("workers"))
          record = ConsumerRecord("orders", 0, 1L, "key", "value")
          _ <- consumer.receive(Chunk.singleton(record))(IO.unit)
          process <- consumer.process(record)(work).attempt.start
          _ <- process.join
          commit <- consumer
            .commitOffsets(Map(new TopicPartition("orders", 0) -> new OffsetAndMetadata(2L)))(work)
            .attempt
            .start
          _ <- commit.join
          await <- metrics.producerMetrics.produce(
            ProducerRecords.one(ProducerRecord("orders", "key", "value").withPartition(0))
          )(_ =>
            IO.pure(
              work.as(Chunk.empty[(ProducerRecord[String, String], org.apache.kafka.clients.producer.RecordMetadata)])
            )
          )
          send <- await.attempt.start
          _ <- send.join
          // A separate physical attempt exercises the counter's supported error attributes.
          // Automatic submission counts intentionally cannot classify broker acknowledgment failures.
          _ <-
            if (outcome == "error") metrics.producerMetrics.recordSendAttempt("orders", Some(0), Some(failure))
            else IO.unit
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

          MetricExpectations.checkAll(
            data,
            List(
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
          ) match {
            case Right(_)     => ()
            case Left(errors) => fail(MetricExpectations.format(errors))
          }
        }
      }
    }
  }
}
