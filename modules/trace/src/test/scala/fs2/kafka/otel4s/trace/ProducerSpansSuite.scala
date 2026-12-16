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

package fs2.kafka.otel4s.trace

import cats.effect.{Deferred, IO, Outcome, Ref, Resource}
import fs2.Chunk
import fs2.kafka._
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.oteljava.testkit.AttributesExpectation
import org.typelevel.otel4s.oteljava.testkit.trace.{
  LinkSetExpectation,
  SpanExpectation,
  StatusExpectation,
  TraceForestExpectation
}
import org.typelevel.otel4s.semconv.attributes.ErrorAttributes
import org.typelevel.otel4s.semconv.experimental.attributes.{
  KafkaExperimentalAttributes,
  MessagingExperimentalAttributes
}
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.trace.{SpanFinalizer, TracerProvider}

import java.util.concurrent.atomic.AtomicInteger

final class ProducerSpansSuite extends KafkaTracingTestSupport {

  private def sendSpan = SpanExpectation
    .producer("send orders")
    .scopeName("fs2.kafka")
    .attributesSubset(
      MessagingExperimentalAttributes.MessagingClientId("explicit-client")
    )

  private def createSpan = root(
    SpanExpectation
      .producer("create orders")
      .status(StatusExpectation.unset)
      .scopeName("fs2.kafka")
      .attributes(
        AttributesExpectation.where("must include the client ID and omit error.type") { attributes =>
          attributes
            .get(MessagingExperimentalAttributes.MessagingClientId)
            .contains(MessagingExperimentalAttributes.MessagingClientId("explicit-client")) &&
          attributes.get(ErrorAttributes.ErrorType).isEmpty
        }
      )
  )

  private def provider = ProducerMetadata.Provider.constant[IO](ProducerMetadata(Some("explicit-client")))
  private val records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))

  for (mode <- List(BatchSpanMode.PerRecordSpans, BatchSpanMode.SharedSendSpan)) {
    test(s"client-free $mode sends prepared records and preserves two-stage completion") {
      KafkaTracerTestkit.create().use { testkit =>
        implicit val tp: TracerProvider[IO] = testkit.tracerProvider
        implicit val contextManager: ContextManager[IO] = testkit.contextManager
        for {
          tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default.withBatchSpanMode(mode))
          completed <- Ref[IO].of(false)
          spans = tracer.producerSpans(provider)
          await <- spans.produce(records ++ records) { prepared =>
            testkit.finishedSpans
              .flatMap { finished =>
                IO {
                  assertExpected(
                    finished,
                    if (mode == BatchSpanMode.PerRecordSpans)
                      TraceForestExpectation.unordered(createSpan, createSpan)
                    else TraceForestExpectation.empty
                  )
                  assertEquals(prepared.size, 2)
                  assert(prepared.forall(_.headers.exists("traceparent")))
                }
              }
              .as(
                completed
                  .set(true)
                  .as(Chunk.empty[(ProducerRecord[String, String], RecordMetadata)])
              )
          }
          before <- testkit.finishedSpans
          isCompleted <- completed.get
          _ <- IO {
            assert(!isCompleted)
            assertExpected(
              before,
              if (mode == BatchSpanMode.PerRecordSpans)
                TraceForestExpectation.unordered(createSpan, createSpan)
              else TraceForestExpectation.empty
            )
          }
          _ <- await
          after <- testkit.finishedSpans
        } yield {
          val creates = after.filter(_.getName == "create orders")
          assertExpected(
            after,
            if (mode == BatchSpanMode.PerRecordSpans)
              TraceForestExpectation.unordered(
                createSpan,
                createSpan,
                root(
                  SpanExpectation
                    .client("send orders")
                    .links(
                      LinkSetExpectation.predicate("must link to both distinct create spans") { links =>
                        creates.map(_.getSpanId).distinct.size == 2 &&
                        links.map(_.getSpanContext).toSet == creates.map(_.getSpanContext).toSet
                      }
                    )
                    .where("create spans must end before submission") { send =>
                      creates.forall(_.getEndEpochNanos <= send.getStartEpochNanos)
                    }
                    .attributesSubset(
                      MessagingExperimentalAttributes.MessagingClientId("explicit-client")
                    )
                )
              )
            else TraceForestExpectation.unordered(root(sendSpan))
          )
        }
      }
    }
  }

  test("one handle supports different key types and attaches broker result attributes") {
    KafkaTracerTestkit.create().use { testkit =>
      implicit val tp: TracerProvider[IO] = testkit.tracerProvider
      implicit val contextManager: ContextManager[IO] = testkit.contextManager
      for {
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        spans = tracer.producerSpans(provider)
        first <- spans.produce(records)(StubKafkaProducer.metadataOnly[String, String]().produce).flatten
        _ <- spans
          .produce(ProducerRecords.one(ProducerRecord("orders", 1, "value")))(
            StubKafkaProducer.metadataOnly[Int, String]().produce
          )
          .flatten
        finished <- testkit.finishedSpans
      } yield {
        assertEquals(first.size, 1)
        val expected = root(
          sendSpan.attributesSubset(
            MessagingExperimentalAttributes.MessagingClientId("explicit-client"),
            KafkaExperimentalAttributes.KafkaOffset(42L)
          )
        )
        assertExpected(finished, TraceForestExpectation.unordered(expected, expected))
      }
    }
  }

  for {
    partition <- List(RecordMetadata.UNKNOWN_PARTITION, 0)
    offset <- List(-1L, 0L, 42L)
    count <- List(1, 2)
  } {
    test(s"result enrichment with partition=$partition offset=$offset count=$count") {
      KafkaTracerTestkit.create().use { testkit =>
        implicit val tp: TracerProvider[IO] = testkit.tracerProvider
        implicit val contextManager: ContextManager[IO] = testkit.contextManager
        val metadata = new RecordMetadata(new TopicPartition("orders", partition), offset, 0, -1L, 0, 0)
        for {
          tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default.withBatchSpanMode(BatchSpanMode.SharedSendSpan))
          _ <- tracer
            .producerSpans(provider)
            .produce(Chunk.from(List.fill(count)(ProducerRecord("orders", "key", "value"))))(
              StubKafkaProducer.withResultMetadata[String, String](metadata).produce
            )
            .flatten
          finished <- testkit.finishedSpans
        } yield assertExpected(
          finished,
          TraceForestExpectation.unordered(
            root(
              SpanExpectation
                .producer("send orders")
                .scopeName("fs2.kafka")
                .attributes(
                  AttributesExpectation.where("only available single-record result metadata must be included") {
                    attributes =>
                      attributes.get(MessagingExperimentalAttributes.MessagingDestinationPartitionId) ==
                        Option.when(count == 1 && partition >= 0)(
                          MessagingExperimentalAttributes.MessagingDestinationPartitionId(partition.toString)
                        ) &&
                        attributes.get(KafkaExperimentalAttributes.KafkaOffset) ==
                        Option.when(count == 1 && offset >= 0)(
                          KafkaExperimentalAttributes.KafkaOffset(offset)
                        )
                  }
                )
            )
          )
        )
      }
    }
  }

  test("empty and noop operations pass original records through without resolving metadata") {
    KafkaTracerTestkit.create().use { testkit =>
      implicit val tp: TracerProvider[IO] = testkit.tracerProvider
      implicit val contextManager: ContextManager[IO] = testkit.contextManager
      val failingProvider = new ProducerMetadata.Provider[IO] {
        def get: IO[ProducerMetadata] = IO.raiseError(new AssertionError("metadata lookup"))
      }
      for {
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        calls <- Ref[IO].of(0)
        _ <- tracer
          .producerSpans(failingProvider)
          .produce(Chunk.empty[ProducerRecord[String, String]]) { prepared =>
            IO(assert(prepared.isEmpty)) *> calls.update(_ + 1).as(IO.pure(Chunk.empty))
          }
          .flatten
        _ <- KafkaTracer
          .noop[IO]
          .producerSpans(failingProvider)
          .produce(records) { prepared =>
            IO(assertEquals(prepared, records)) *> calls.update(_ + 1).as(IO.pure(Chunk.empty))
          }
          .flatten
        count <- calls.get
        finished <- testkit.finishedSpans
      } yield {
        assertEquals(count, 2)
        assertEquals(finished, Nil)
      }
    }
  }

  test("suppression still injects ambient context and preserves recognized record headers") {
    KafkaTracerTestkit.create().use { testkit =>
      implicit val tp: TracerProvider[IO] = testkit.tracerProvider
      implicit val contextManager: ContextManager[IO] = testkit.contextManager
      for {
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default.withoutSendSpans)
        prepared <- testkit.appTracer.span("app").surround {
          tracer
            .producerSpans(provider)
            .produce(records) { prepared =>
              IO.pure(
                IO.pure(
                  prepared.map(
                    _ -> new RecordMetadata(
                      new TopicPartition("orders", 0),
                      42L,
                      0,
                      0L,
                      0,
                      0
                    )
                  )
                )
              )
            }
            .flatten
        }
        original = prepared.map(_._1)
        _ <- tracer
          .producerSpans(provider)
          .produce(original) { next =>
            IO(assertEquals(next, original)).as(IO.pure(Chunk.empty))
          }
          .flatten
        finished <- testkit.finishedSpans
      } yield assertExpected(finished, TraceForestExpectation.unordered(root(SpanExpectation.internal("app"))))
    }
  }

  test("repeated acknowledgment executes each time and finalizes the send span only once") {
    KafkaTracerTestkit.create().use { testkit =>
      implicit val tp: TracerProvider[IO] = testkit.tracerProvider
      implicit val contextManager: ContextManager[IO] = testkit.contextManager
      val finalizations = new AtomicInteger(0)
      val strategy: SpanFinalizer.Strategy = { case Resource.ExitCase.Succeeded =>
        finalizations.incrementAndGet()
        SpanFinalizer.addAttribute(Attribute("test.finalized", true))
      }
      val config = KafkaTracer.Config.default.withSendSpanSetup { _ =>
        Some(KafkaTracer.Config.SpanSetup.Send("send orders", Attributes.empty, strategy))
      }
      for {
        tracer <- KafkaTracer.create[IO](config)
        calls <- Ref.of[IO, Int](0)
        await <- tracer.producerSpans(provider).produce(records) { _ =>
          testkit.appTracer
            .withCurrentSpanOrNoop(_.addAttribute(Attribute("test.submitted", true)))
            .as(
              calls.updateAndGet(_ + 1).flatMap { offset =>
                testkit.appTracer.withCurrentSpanOrNoop(_.addAttribute(Attribute("test.acknowledged", true))) *>
                  IO.pure(
                    Chunk.singleton(
                      records.head.get ->
                        new RecordMetadata(new TopicPartition("orders", 0), offset.toLong, 0, -1L, 0, 0)
                    )
                  )
              }
            )
        }
        first <- await
        second <- await
        count <- calls.get
        finished <- testkit.finishedSpans
      } yield {
        assertEquals(first.head.get._2.offset(), 1L)
        assertEquals(second.head.get._2.offset(), 2L)
        assertEquals(count, 2)
        assertEquals(finalizations.get(), 1)
        assertExpected(
          finished,
          TraceForestExpectation.unordered(
            root(
              sendSpan
                .status(StatusExpectation.unset)
                .attributesSubset(
                  KafkaExperimentalAttributes.KafkaOffset(1L),
                  Attribute("test.submitted", true),
                  Attribute("test.acknowledged", true),
                  Attribute("test.finalized", true)
                )
            )
          )
        )
      }
    }
  }

  for (cancelFirst <- List(false, true)) {
    test(
      s"a later successful acknowledgment cannot overwrite the first ${if (cancelFirst) "cancellation" else "failure"}"
    ) {
      KafkaTracerTestkit.create().use { testkit =>
        implicit val tp: TracerProvider[IO] = testkit.tracerProvider
        implicit val contextManager: ContextManager[IO] = testkit.contextManager
        val failure = new RuntimeException("first acknowledgment failed")
        val result: ProducerResult[String, String] =
          Chunk.singleton(records.head.get -> new RecordMetadata(new TopicPartition("orders", 0), 42L, 0, -1L, 0, 0))
        for {
          tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
          calls <- Ref.of[IO, Int](0)
          firstStarted <- Deferred[IO, Unit]
          secondStarted <- Deferred[IO, Unit]
          finishFirst <- Deferred[IO, Unit]
          finishSecond <- Deferred[IO, Unit]
          await <- tracer.producerSpans(provider).produce(records) { _ =>
            IO.pure(calls.updateAndGet(_ + 1).flatMap {
              case 1 =>
                firstStarted.complete(()) *> finishFirst.get *> IO.raiseError[ProducerResult[String, String]](failure)
              case _ => secondStarted.complete(()) *> finishSecond.get.as(result)
            })
          }
          first <- await.start
          _ <- firstStarted.get
          second <- await.start
          _ <- secondStarted.get
          _ <- if (cancelFirst) first.cancel else finishFirst.complete(()).void
          outcome <- first.join
          _ <- finishSecond.complete(())
          secondResult <- second.joinWithNever
          finished <- testkit.finishedSpans
        } yield {
          if (cancelFirst) assert(outcome.isCanceled)
          else assertEquals(outcome, Outcome.Errored[IO, Throwable, ProducerResult[String, String]](failure))
          assertEquals(secondResult, result)
          assertExpected(
            finished,
            TraceForestExpectation.unordered(
              root(
                sendSpan
                  .status(StatusExpectation.error.description(if (cancelFirst) "canceled" else failure.getMessage))
                  .eventCount(if (cancelFirst) 0 else 1)
                  .attributesSubset(
                    ErrorAttributes.ErrorType(if (cancelFirst) "canceled" else "java.lang.RuntimeException")
                  )
                  .attributes(AttributesExpectation.where("a losing success must not add broker result metadata") {
                    attributes =>
                      attributes.get(KafkaExperimentalAttributes.KafkaOffset).isEmpty &&
                      attributes.get(MessagingExperimentalAttributes.MessagingDestinationPartitionId).isEmpty
                  })
              )
            )
          )
        }
      }
    }
  }

  for (ackStage <- List(false, true)) {
    test(s"failure finalizes once at acknowledgment stage = $ackStage") {
      KafkaTracerTestkit.create().use { testkit =>
        implicit val tp: TracerProvider[IO] = testkit.tracerProvider
        implicit val contextManager: ContextManager[IO] = testkit.contextManager
        val failure = new RuntimeException("send failed")
        for {
          tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
          result <- tracer
            .producerSpans(provider)
            .produce(records ++ records) { _ =>
              if (ackStage) IO.pure(IO.raiseError[ProducerResult[String, String]](failure))
              else IO.raiseError[IO[ProducerResult[String, String]]](failure)
            }
            .flatten
            .attempt
          finished <- testkit.finishedSpans
        } yield {
          assertEquals(result, Left(failure))
          assertExpected(
            finished,
            TraceForestExpectation.unordered(
              createSpan,
              createSpan,
              root(
                SpanExpectation
                  .client("send orders")
                  .status(StatusExpectation.error)
                  .attributesSubset(ErrorAttributes.ErrorType("java.lang.RuntimeException"))
              )
            )
          )
        }
      }
    }

    test(s"cancellation finalizes once at acknowledgment stage = $ackStage") {
      KafkaTracerTestkit.create().use { testkit =>
        implicit val tp: TracerProvider[IO] = testkit.tracerProvider
        implicit val contextManager: ContextManager[IO] = testkit.contextManager
        for {
          tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
          started <- Deferred[IO, Unit]
          pending = started.complete(()) *> IO.never[ProducerResult[String, String]]
          fiber <- tracer
            .producerSpans(provider)
            .produce(records ++ records) { _ =>
              if (ackStage) IO.pure(pending) else pending.map(IO.pure(_))
            }
            .flatten
            .start
          _ <- started.get
          _ <- fiber.cancel
          finished <- testkit.finishedSpans
        } yield assertExpected(
          finished,
          TraceForestExpectation.unordered(
            createSpan,
            createSpan,
            root(
              SpanExpectation
                .client("send orders")
                .status(StatusExpectation.error)
                .attributesSubset(ErrorAttributes.ErrorType("canceled"))
            )
          )
        )
      }
    }
  }

  test("an abandoned acknowledgment leaves the send span unfinished and does not evaluate the effect") {
    KafkaTracerTestkit.create().use { testkit =>
      implicit val tp: TracerProvider[IO] = testkit.tracerProvider
      implicit val contextManager: ContextManager[IO] = testkit.contextManager
      for {
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        calls <- Ref.of[IO, Int](0)
        _ <- tracer.producerSpans(provider).produce(records)(_ => IO.pure(calls.update(_ + 1).as(Chunk.empty)))
        finished <- testkit.finishedSpans
        count <- calls.get
      } yield {
        assertEquals(count, 0)
        assertExpected(finished, TraceForestExpectation.empty)
      }
    }
  }

  test("repeated awaits preserve execution and results while the first result owns span attributes") {
    KafkaTracerTestkit.create().use { testkit =>
      implicit val tp: TracerProvider[IO] = testkit.tracerProvider
      implicit val contextManager: ContextManager[IO] = testkit.contextManager
      for {
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        calls <- Ref.of[IO, Long](0L)
        await <- tracer.producerSpans(provider).produce(records) { prepared =>
          IO.pure(calls.updateAndGet(_ + 1).map { offset =>
            prepared.map(record => record -> new RecordMetadata(new TopicPartition("orders", 0), offset, 0, -1L, 0, 0))
          })
        }
        before <- testkit.finishedSpans
        _ <- IO(assertExpected(before, TraceForestExpectation.empty))
        first <- await
        second <- await
        finished <- testkit.finishedSpans
      } yield {
        assertEquals(first.head.map(_._2.offset()), Some(1L))
        assertEquals(second.head.map(_._2.offset()), Some(2L))
        assertExpected(
          finished,
          TraceForestExpectation.unordered(
            root(sendSpan.status(StatusExpectation.unset).attributesSubset(KafkaExperimentalAttributes.KafkaOffset(1L)))
          )
        )
      }
    }
  }

  for (winner <- List("failure", "cancellation")) {
    test(s"concurrent awaits preserve the first $winner when a slower evaluation succeeds") {
      KafkaTracerTestkit.create().use { testkit =>
        implicit val tp: TracerProvider[IO] = testkit.tracerProvider
        implicit val contextManager: ContextManager[IO] = testkit.contextManager
        val failure = new RuntimeException("first terminal outcome")
        for {
          tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
          calls <- Ref.of[IO, Int](0)
          started <- Deferred[IO, Unit]
          gate <- Deferred[IO, Unit]
          await <- tracer.producerSpans(provider).produce(records) { prepared =>
            IO.pure(calls.getAndUpdate(_ + 1).flatMap {
              case 0 =>
                started.complete(()) *> gate.get.as(
                  prepared
                    .map(record => record -> new RecordMetadata(new TopicPartition("orders", 0), 42L, 0, -1L, 0, 0))
                )
              case _ if winner == "failure" => IO.raiseError[ProducerResult[String, String]](failure)
              case _                        => IO.canceled *> IO.never[ProducerResult[String, String]]
            })
          }
          slow <- await.start
          _ <- started.get
          fast <- await.attempt.start
          _ <- fast.join
          _ <- gate.complete(())
          result <- slow.joinWithNever
          count <- calls.get
          finished <- testkit.finishedSpans
        } yield {
          assertEquals(count, 2)
          assertEquals(result.head.map(_._2.offset()), Some(42L))
          assertExpected(
            finished,
            TraceForestExpectation.unordered(
              root(
                sendSpan
                  .status(StatusExpectation.error)
                  .attributesExact(
                    MessagingExperimentalAttributes.MessagingSystemName(
                      MessagingExperimentalAttributes.MessagingSystemNameValue.Kafka
                    ),
                    MessagingExperimentalAttributes.MessagingOperationName("send"),
                    MessagingExperimentalAttributes.MessagingOperationType("send"),
                    MessagingExperimentalAttributes.MessagingDestinationName("orders"),
                    MessagingExperimentalAttributes.MessagingClientId("explicit-client"),
                    KafkaExperimentalAttributes.KafkaMessageKey("key"),
                    ErrorAttributes.ErrorType(if (winner == "failure") "java.lang.RuntimeException" else "canceled")
                  )
              )
            )
          )
        }
      }
    }
  }

}
