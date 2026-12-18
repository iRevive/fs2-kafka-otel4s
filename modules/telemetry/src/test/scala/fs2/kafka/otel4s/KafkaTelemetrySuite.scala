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

package fs2.kafka.otel4s

import fs2.kafka.otel4s.internal.StubKafkaProducer
import fs2.kafka.otel4s.internal.TestTemporal
import cats.effect.{IO, Ref}
import fs2.kafka._
import fs2.kafka.otel4s.metrics.KafkaMetrics
import fs2.kafka.otel4s.trace._
import org.typelevel.otel4s.{Attribute, Attributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.oteljava.testkit.trace.{SpanExpectation, TraceForestExpectation}
import org.typelevel.otel4s.oteljava.testkit.metrics.{MetricExpectation, MetricExpectations, PointExpectation}
import scala.concurrent.duration._

@scala.annotation.nowarn("msg=method withSerializers in trait InstrumentedKafkaProducer is deprecated")
final class KafkaTelemetrySuite extends KafkaTracingTestSupport {
  for {
    tracing <- List(true, false)
    metrics <- List(true, false)
    signal <- List("tracing", "metrics", "combined")
  } {
    test(s"explicit operations select their signals: $signal tracing=$tracing metrics=$metrics") {
      OtelJavaTestkit
        .inMemory[IO](
          _.addTextMapPropagators(io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator.getInstance())
        )
        .use { kit =>
          implicit val tp: TracerProvider[IO] = if (tracing) kit.tracerProvider else null
          implicit val mp: MeterProvider[IO] = if (metrics) kit.meterProvider else null
          implicit val cm: ContextManager[IO] = kit.contextManager
          val traceExpected = tracing && signal != "metrics"
          val metricsExpected = metrics && signal != "tracing"
          val metadataAccess = IO.raiseError[Nothing](new IllegalStateException("unexpected tracing metadata lookup"))
          val record = ConsumerRecord("orders", 0, 1L, "key", "value")
          val records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
          val offsets = Map(
            new org.apache.kafka.common.TopicPartition("orders", 0) ->
              new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
          )
          for {
            calls <- Ref.of[IO, Int](0)
            producerReads <- Ref.of[IO, Int](0)
            consumerReads <- Ref.of[IO, Int](0)
            producerMetadata = new ProducerMetadata.Provider[IO] {
              def get: IO[ProducerMetadata] =
                if (traceExpected) producerReads.update(_ + 1).as(ProducerMetadata(Some("publisher")))
                else metadataAccess
            }
            consumerMetadata = new ConsumerMetadata.Provider[IO] {
              def get: IO[ConsumerMetadata] =
                if (traceExpected || (signal == "combined" && metrics))
                  consumerReads.update(_ + 1).as(ConsumerMetadata(Some("reader"), Some("workers")))
                else metadataAccess
            }
            configured =
              (if (tracing) KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
               else
                 KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))).withoutTracing)
            config = if (metrics) configured else configured.withoutMetrics
            telemetry <- KafkaTelemetry.create[IO](config)
            producer <- StubKafkaProducer.recorder[String, String]()
            _ <- signal match {
              case "tracing" =>
                val consumer = telemetry.consumerSpans(consumerMetadata)
                consumer.receive(fs2.Chunk.singleton(record))(calls.update(_ + 1)) *>
                  consumer.process(record)(calls.update(_ + 1)) *>
                  consumer.commitOffsets(offsets)(calls.update(_ + 1)) *>
                  telemetry.producerSpans(producerMetadata).produce(records)(producer.produce).flatten.void
              case "metrics" =>
                // Metrics-only accessors must work without key rendering evidence.
                final class OpaqueKey
                val opaque = new OpaqueKey
                val consumer = telemetry.consumerMetrics(Some("workers"))
                val opaqueRecord = ConsumerRecord("orders", 0, 1L, opaque, "value")
                for {
                  raw <- StubKafkaProducer.recorder[OpaqueKey, String]()
                  _ <- consumer.receive(fs2.Chunk.singleton(opaqueRecord))(calls.update(_ + 1))
                  _ <- consumer.process(opaqueRecord)(calls.update(_ + 1))
                  _ <- consumer.commitOffsets(offsets)(calls.update(_ + 1))
                  _ <- telemetry.producerMetrics
                    .produce(ProducerRecords.one(ProducerRecord("orders", opaque, "value")))(raw.produce)
                    .flatten
                  sent <- raw.getCaptured
                  _ = assertEquals(sent.head.get.headers.toChain.isEmpty, true)
                } yield ()
              case _ =>
                // Combined metrics need group metadata even when tracing is disabled.
                val consumer = telemetry.consumerTelemetry(consumerMetadata)
                consumer.receive(fs2.Chunk.singleton(record))(calls.update(_ + 1)) *>
                  consumer.process(record)(calls.update(_ + 1)) *>
                  consumer.commitOffsets(offsets)(calls.update(_ + 1)) *>
                  telemetry.producerTelemetry(producerMetadata).produce(records)(producer.produce).flatten.void
            }
            count <- calls.get
            producerLookups <- producerReads.get
            consumerLookups <- consumerReads.get
            sent <- producer.getCaptured
            spans <- kit.finishedSpans
            measurements <- kit.collectMetrics
          } yield {
            assertEquals(count, 3)
            assertEquals(producerLookups, if (traceExpected) 1 else 0)
            assertEquals(consumerLookups, if (traceExpected || (signal == "combined" && metrics)) 3 else 0)
            if (signal != "metrics") assertEquals(sent.head.get.headers.toChain.nonEmpty, traceExpected)
            assertExpected(
              spans,
              if (traceExpected)
                TraceForestExpectation.unordered(
                  root(SpanExpectation.client("poll orders")),
                  root(SpanExpectation.consumer("process orders")),
                  root(SpanExpectation.client("commit orders")),
                  root(SpanExpectation.producer("send orders"))
                )
              else TraceForestExpectation.empty
            )
            val expected =
              if (metricsExpected)
                List(
                  MetricExpectation
                    .histogram("messaging.process.duration")
                    .exactlyPoints(PointExpectation.histogram.count(1)),
                  MetricExpectation
                    .histogram("messaging.client.operation.duration")
                    .exactlyPoints(PointExpectation.histogram.count(1), PointExpectation.histogram.count(1)),
                  MetricExpectation
                    .sum[Long]("messaging.client.consumed.messages")
                    .exactlyPoints(PointExpectation.numeric(1L)),
                  MetricExpectation
                    .sum[Long]("messaging.client.sent.messages")
                    .exactlyPoints(PointExpectation.numeric(1L))
                )
              else Nil
            assertEquals(MetricExpectations.checkAll(measurements, expected), Right(()))
          }
        }
    }
  }

  for (tracing <- List(true, false); metrics <- List(true, false)) {
    test(s"inherited producer helpers emit tracing only: tracing=$tracing metrics=$metrics") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        // A disabled signal must not access its provider, including through inherited helpers.
        implicit val tp: TracerProvider[IO] = if (tracing) kit.tracerProvider else null
        implicit val mp: MeterProvider[IO] = if (metrics) kit.meterProvider else null
        implicit val cm: ContextManager[IO] = kit.contextManager
        val tracingConfig =
          if (tracing) KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          else KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))).withoutTracing
        val config = if (metrics) tracingConfig else tracingConfig.withoutMetrics
        for {
          telemetry <- KafkaTelemetry.create[IO](config)
          raw <- StubKafkaProducer.recorder[String, String]()
          producer: TracedKafkaProducer[IO, String, String] = telemetry.producer(raw)
          record <- producer.injectHeaders(ProducerRecord("orders", "key", "value"))
          records <- producer.injectHeaders(ProducerRecords.one(record))
          _ <- producer.spans.produce(records)(raw.produce).flatten
          helperMetrics <- kit.collectMetrics
          _ <- producer.produce(records).flatten
          spans <- kit.finishedSpans
          measurements <- kit.collectMetrics
        } yield {
          assertEquals(MetricExpectations.checkAll(helperMetrics, Nil), Right(()))
          assertExpected(
            spans,
            if (tracing)
              TraceForestExpectation.unordered(
                root(SpanExpectation.producer("send orders")),
                root(SpanExpectation.producer("send orders"))
              )
            else TraceForestExpectation.empty
          )
          assertEquals(
            MetricExpectations.checkAll(
              measurements,
              if (metrics)
                List(
                  MetricExpectation
                    .histogram("messaging.client.operation.duration")
                    .exactlyPoints(
                      PointExpectation.histogram.count(1)
                    ),
                  MetricExpectation
                    .sum[Long]("messaging.client.sent.messages")
                    .exactlyPoints(PointExpectation.numeric(1L))
                )
              else Nil
            ),
            Right(())
          )
        }
      }
    }
  }

  test("upstream producer pipes and both serializer paths retain tracing and metrics") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      final class OpaqueKey
      for {
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        )
        tracer <- KafkaTracer.create[IO](KafkaTracer.Config.default)
        metrics <- KafkaMetrics.create[IO](KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        raw <- StubKafkaProducer.recorder[String, String]()
        bound = telemetry.producer(raw)
        plain = bound.withSerializers(Serializer.asNull[IO, Int], Serializer.asNull[IO, String])
        opaque = bound.withSerializers(Serializer.asNull[IO, OpaqueKey], Serializer.asNull[IO, String])
        evidenced = bound.tracedWithSerializers(Serializer.asNull[IO, Int], Serializer.asNull[IO, String])
        upstream: KafkaProducer[IO, Int, String] = plain
          .imapK[IO](cats.arrow.FunctionK.id[IO], cats.arrow.FunctionK.id[IO])
        _ <- fs2.Stream
          .emit(ProducerRecords.one(ProducerRecord("orders", 42, "value")))
          .covary[IO]
          .through(KafkaProducer.pipe(upstream))
          .compile
          .drain
        _ <- opaque.produce(ProducerRecords.one(ProducerRecord("orders", new OpaqueKey, "value"))).flatten
        _ <- evidenced.produce(ProducerRecords.one(ProducerRecord("orders", 42, "value"))).flatten
        completions <- raw.getCompletions
        spans <- kit.finishedSpans
        measurements <- kit.collectMetrics
      } yield {
        assertEquals(completions, 3)
        val attributes = Attributes(
          Attribute("messaging.system.name", "kafka"),
          Attribute("messaging.operation.name", "send"),
          Attribute("messaging.operation.type", "send"),
          Attribute("messaging.destination.name", "orders"),
          Attribute("messaging.client.id", "producer-client")
        )
        assertExpected(
          spans,
          TraceForestExpectation.unordered(
            root(SpanExpectation.producer("send orders").attributesExact(attributes)),
            root(SpanExpectation.producer("send orders").attributesExact(attributes)),
            root(
              SpanExpectation
                .producer("send orders")
                .attributesExact(attributes ++ Attributes(Attribute("kafka.message.key", "42")))
            )
          )
        )
        assertEquals(
          MetricExpectations.checkAll(
            measurements,
            List(
              MetricExpectation
                .histogram("messaging.client.operation.duration")
                .exactlyPoints(
                  PointExpectation.histogram
                    .count(3)
                    .attributesExact(
                      Attributes(
                        Attribute("messaging.system.name", "kafka"),
                        Attribute("messaging.operation.name", "send"),
                        Attribute("messaging.operation.type", "send")
                      )
                    )
                )
            )
          ),
          Right(())
        )
        intercept[IllegalArgumentException](telemetry.producer(bound))
        intercept[IllegalArgumentException](tracer.producer(plain))
        intercept[IllegalArgumentException](metrics.producer(evidenced))
      }
    }
  }

  test("combined producer forwards upstream configuration and transaction primitives") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      for {
        events <- Ref.of[IO, Vector[String]](Vector.empty)
        offsets = Map(
          new org.apache.kafka.common.TopicPartition("orders", 0) ->
            new org.apache.kafka.clients.consumer.OffsetAndMetadata(42L)
        )
        group = new org.apache.kafka.clients.consumer.ConsumerGroupMetadata(
          "workers",
          0,
          "member",
          java.util.Optional.empty[String]()
        )
        settings = ProducerSettings[IO, String, String](Serializer.asNull[IO, String], Serializer.asNull[IO, String])
        raw = new StubKafkaProducer[String, String](settings) {
          override def initTransactions: IO[Unit] = events.update(_ :+ "init")
          override def transaction: cats.effect.Resource[IO, Unit] =
            cats.effect.Resource.make(events.update(_ :+ "begin"))(_ => events.update(_ :+ "end"))
          override def sendOffsetsToTransaction(
              actualOffsets: Map[
                org.apache.kafka.common.TopicPartition,
                org.apache.kafka.clients.consumer.OffsetAndMetadata
              ],
              actualGroup: org.apache.kafka.clients.consumer.ConsumerGroupMetadata
          ): IO[Unit] = IO {
            assertEquals(actualOffsets, offsets)
            assertEquals(actualGroup, group)
          } *> events.update(_ :+ "offsets")
          override def metrics: IO[Map[org.apache.kafka.common.MetricName, org.apache.kafka.common.Metric]] =
            events.update(_ :+ "metrics").as(Map.empty)
          override def partitionsFor(topic: String): IO[List[org.apache.kafka.common.PartitionInfo]] =
            events.update(_ :+ topic).as(Nil)
        }
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
        )
        producer: KafkaProducer.WithSettings[IO, String, String] = telemetry.producer(raw)
        _ <- producer.initTransactions
        _ <- producer.transaction.use(_ => producer.sendOffsetsToTransaction(offsets, group))
        metricData <- producer.metrics
        partitions <- producer.partitionsFor("orders")
        recorded <- events.get
      } yield {
        assertEquals(producer.settings, settings)
        assertEquals(metricData, Map.empty[org.apache.kafka.common.MetricName, org.apache.kafka.common.Metric])
        assertEquals(partitions, List.empty[org.apache.kafka.common.PartitionInfo])
        assertEquals(recorded, Vector("init", "begin", "offsets", "end", "metrics", "orders"))
      }
    }
  }

  for (tracing <- List(true, false); metrics <- List(true, false); lowLevel <- List(false, true)) {
    test(s"shared producer owner: tracing=$tracing metrics=$metrics lowLevel=$lowLevel") {
      OtelJavaTestkit
        .inMemory[IO](
          _.addTextMapPropagators(io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator.getInstance())
        )
        .use { kit =>
          implicit val tp: TracerProvider[IO] = kit.tracerProvider
          implicit val mp: MeterProvider[IO] = kit.meterProvider
          implicit val cm: ContextManager[IO] = kit.contextManager
          for {
            now <- Ref.of[IO, FiniteDuration](10.seconds)
            temporal = TestTemporal(now.get.map(_ + 90.seconds), now.get)
            config =
              (if (tracing) KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
               else
                 KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))).withoutTracing)
            configured =
              if (metrics)
                config.withMetrics(
                  KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)).withDestinationNames(Set("orders"))
                )
              else config.withoutMetrics
            telemetry <- KafkaTelemetry.create[IO](configured)(temporal, tp, mp, cm)
            producer <- StubKafkaProducer.recorder[String, String]()
            records = ProducerRecords.one(ProducerRecord("orders", "key", "value"))
            await <-
              if (lowLevel)
                telemetry
                  .producerTelemetry(ProducerMetadata.Provider.constant[IO](ProducerMetadata(None)))
                  .produce(records)(producer.produce)
              else telemetry.producer(producer).produce(records)
            _ <- now.set(12.seconds)
            _ <- await
            _ <- await
            completions <- producer.getCompletions
            captured <- producer.getCaptured
            spans <- kit.finishedSpans
            measurements <- kit.collectMetrics
          } yield {
            assertEquals(completions, 2)
            assertEquals(captured.head.get.headers.toChain.nonEmpty, tracing)
            assertExpected(
              spans,
              if (tracing)
                TraceForestExpectation.unordered(
                  root(
                    SpanExpectation
                      .producer("send orders")
                      .scopeName("fs2.kafka")
                      .startTimestamp(100.seconds)
                      .endTimestamp(102.seconds)
                  )
                )
              else TraceForestExpectation.empty
            )
            val expected =
              if (metrics)
                List(
                  MetricExpectation
                    .histogram("messaging.client.operation.duration")
                    .unit("s")
                    .scopeName("fs2.kafka")
                    .exactlyPoints(
                      PointExpectation.histogram
                        .count(1)
                        .sum(2.0)
                        .attributesExact(
                          Attributes(
                            Attribute("messaging.system.name", "kafka"),
                            Attribute("messaging.operation.name", "send"),
                            Attribute("messaging.operation.type", "send"),
                            Attribute("messaging.destination.name", "orders")
                          )
                        )
                    )
                )
              else Nil
            val sent =
              if (metrics)
                List(
                  MetricExpectation
                    .sum[Long]("messaging.client.sent.messages")
                    .exactlyPoints(
                      PointExpectation
                        .numeric(1L)
                        .attributesExact(
                          Attributes(
                            Attribute("messaging.system.name", "kafka"),
                            Attribute("messaging.operation.name", "send"),
                            Attribute("messaging.destination.name", "orders")
                          )
                        )
                    )
                )
              else Nil
            MetricExpectations.checkAll(measurements, expected ++ sent) match {
              case Right(_)     => ()
              case Left(errors) => fail(MetricExpectations.format(errors))
            }
          }
        }
    }
  }

  test("a failing metric destination mapper is contained and diagnosed once") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      val error = new IllegalArgumentException("mapping")
      for {
        errors <- Ref.of[IO, List[Throwable]](Nil)
        metrics <- KafkaMetrics
          .create[IO](
            KafkaMetrics.Config
              .default[IO](IO.raiseError[Unit](_))
              .withDestinationMapping(_ => throw error)
              .withErrorReporter(e => errors.update(e :: _))
          )
        result <- metrics.consumerMetrics(None).process(ConsumerRecord("orders", 0, 1L, "key", "value"))(IO.pure(42))
        reported <- errors.get
        collected <- kit.collectMetrics
      } yield {
        assertEquals(result, 42)
        assertEquals(reported, List(error))
        assertEquals(MetricExpectations.checkAll(collected, Nil), Right(()))
      }
    }
  }

  for {
    sampled <- List(true, false)
    outcome <- List("success", "error", "cancel")
    lowLevel <- List(false, true)
    wallEnd <- List(99.seconds, 105.seconds)
  } {
    test(s"process freezes wall end independently of duration: $sampled/$outcome lowLevel=$lowLevel end=$wallEnd") {
      OtelJavaTestkit
        .inMemory[IO](
          _.addTracerProviderCustomizer(
            _.setSampler(
              if (sampled) io.opentelemetry.sdk.trace.samplers.Sampler.alwaysOn()
              else io.opentelemetry.sdk.trace.samplers.Sampler.alwaysOff()
            )
          )
        )
        .use { kit =>
          implicit val tp: TracerProvider[IO] = kit.tracerProvider
          implicit val mp: MeterProvider[IO] = kit.meterProvider
          implicit val cm: ContextManager[IO] = kit.contextManager
          val failure = new IllegalStateException("handler")
          for {
            now <- Ref.of[IO, FiniteDuration](10.seconds)
            wall <- Ref.of[IO, FiniteDuration](100.seconds)
            temporal = TestTemporal(wall.get, now.get)
            telemetry <- KafkaTelemetry
              .create[IO](KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))))(
                temporal,
                tp,
                mp,
                cm
              )
            work = wall.set(wallEnd) *> now.set(12.seconds) *> (outcome match {
              case "error"  => IO.raiseError[Unit](failure)
              case "cancel" => IO.canceled *> IO.never[Unit]
              case _        => IO.unit
            })
            record = ConsumerRecord("orders", 0, 1L, "key", "value")
            operation =
              if (lowLevel)
                telemetry
                  .consumerTelemetry(
                    ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("consumer-group")))
                  )
                  .process(record)(work)
              else telemetry.consumer(StubKafkaConsumer.metadataOnly[String, String]()).process(record)(work)
            fiber <- operation.attempt.start
            _ <- fiber.join
            spans <- kit.finishedSpans
            measurements <- kit.collectMetrics
          } yield {
            assertExpected(
              spans,
              if (sampled)
                TraceForestExpectation.unordered(
                  root(
                    SpanExpectation
                      .consumer("process orders")
                      .scopeName("fs2.kafka")
                      .startTimestamp(100.seconds)
                      .endTimestamp(wallEnd)
                      .status(
                        if (outcome == "success") org.typelevel.otel4s.oteljava.testkit.trace.StatusExpectation.unset
                        else org.typelevel.otel4s.oteljava.testkit.trace.StatusExpectation.error
                      )
                  )
                )
              else TraceForestExpectation.empty
            )
            val attributes = Attributes(
              Attribute("messaging.system.name", "kafka"),
              Attribute("messaging.operation.name", "process"),
              Attribute("messaging.consumer.group.name", "consumer-group")
            ) ++ (outcome match {
              case "error"  => Attributes(Attribute("error.type", "java.lang.IllegalStateException"))
              case "cancel" => Attributes(Attribute("error.type", "canceled"))
              case _        => Attributes.empty
            })
            MetricExpectations.checkAll(
              measurements,
              List(
                MetricExpectation
                  .histogram("messaging.process.duration")
                  .unit("s")
                  .exactlyPoints(
                    PointExpectation.histogram.count(1).sum(2.0).attributesExact(attributes)
                  )
              )
            ) match {
              case Right(_)     => ()
              case Left(errors) => fail(MetricExpectations.format(errors))
            }
          }
        }
    }
  }

  test("disabled sends skip destination mapping and retain the original two-stage effect") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      for {
        errors <- Ref.of[IO, Int](0)
        config = KafkaMetrics.Config
          .default[IO](IO.raiseError[Unit](_))
          .withoutSends
          .withoutSentCounts
          .withDestinationMapping(_ => throw new IllegalStateException("disabled mapper"))
        metrics <- KafkaMetrics.create[IO](config.withErrorReporter(_ => errors.update(_ + 1)))
        producer <- StubKafkaProducer.recorder[String, String]()
        await <- metrics.producerMetrics.produce(ProducerRecords.one(ProducerRecord("orders", "key", "value")))(
          producer.produce
        )
        _ <- await
        count <- producer.getCompletions
        reported <- errors.get
      } yield {
        assertEquals(count, 1)
        assertEquals(reported, 0)
      }
    }
  }

  for (tracing <- List(true, false); metrics <- List(true, false)) {
    test(s"empty low-level inputs bypass metadata and telemetry: $tracing/$metrics") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val consumerMetadata = new ConsumerMetadata.Provider[IO] {
          def get: IO[ConsumerMetadata] = IO.raiseError(new IllegalStateException("unexpected metadata"))
        }
        val producerMetadata = new ProducerMetadata.Provider[IO] {
          def get: IO[ProducerMetadata] = IO.raiseError(new IllegalStateException("unexpected metadata"))
        }
        val tracingConfig =
          if (tracing) KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          else KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))).withoutTracing
        val config = if (metrics) tracingConfig else tracingConfig.withoutMetrics
        for {
          calls <- Ref.of[IO, Int](0)
          telemetry <- KafkaTelemetry.create[IO](config)
          consumer = telemetry.consumerTelemetry(consumerMetadata)
          _ <- consumer.processBatch(fs2.Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
          _ <- consumer.receive(fs2.Chunk.empty[ConsumerRecord[String, String]])(calls.update(_ + 1))
          _ <- consumer.commitOffsets(Map.empty)(calls.update(_ + 1))
          _ <- telemetry
            .producerTelemetry(producerMetadata)
            .produce(fs2.Chunk.empty[ProducerRecord[String, String]])(_ =>
              calls
                .update(_ + 1)
                .as(
                  IO.pure(
                    fs2.Chunk.empty[(ProducerRecord[String, String], org.apache.kafka.clients.producer.RecordMetadata)]
                  )
                )
            )
            .flatten
          count <- calls.get
          spans <- kit.finishedSpans
          data <- kit.collectMetrics
        } yield {
          assertEquals(count, 4)
          assertExpected(spans, TraceForestExpectation.empty)
          assertEquals(MetricExpectations.checkAll(data, Nil), Right(()))
        }
      }
    }
  }

  for (tracing <- List(true, false); metrics <- List(true, false)) {
    test(s"low-level consumer signals share delivery and commit boundaries: $tracing/$metrics") {
      OtelJavaTestkit.inMemory[IO]().use { kit =>
        implicit val tp: TracerProvider[IO] = kit.tracerProvider
        implicit val mp: MeterProvider[IO] = kit.meterProvider
        implicit val cm: ContextManager[IO] = kit.contextManager
        val tracingConfig =
          if (tracing) KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
          else KafkaTelemetry.Config.default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_))).withoutTracing
        val config = if (metrics) tracingConfig else tracingConfig.withoutMetrics
        for {
          calls <- Ref.of[IO, Int](0)
          telemetry <- KafkaTelemetry.create[IO](config)
          operations = telemetry.consumerTelemetry(
            ConsumerMetadata.Provider.constant[IO](ConsumerMetadata(None, Some("workers")))
          )
          records = fs2.Chunk.singleton(ConsumerRecord("orders", 0, 1L, "key", "value"))
          _ <- operations.receive(records)(calls.update(_ + 1))
          _ <- operations.processBatch(records)(calls.update(_ + 1))
          _ <- operations.commitOffsets(
            Map(
              new org.apache.kafka.common.TopicPartition("orders", 0) ->
                new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
            )
          )(calls.update(_ + 1))
          count <- calls.get
          spans <- kit.finishedSpans
          data <- kit.collectMetrics
        } yield {
          assertEquals(count, 3)
          assertExpected(
            spans,
            if (tracing)
              TraceForestExpectation.unordered(
                root(SpanExpectation.client("poll orders")),
                root(SpanExpectation.consumer("process orders")),
                root(SpanExpectation.client("commit orders"))
              )
            else TraceForestExpectation.empty
          )
          def attributes(operation: String): Attributes = Attributes(
            Attribute("messaging.system.name", "kafka"),
            Attribute("messaging.consumer.group.name", "workers"),
            Attribute("messaging.operation.name", operation)
          )
          val expected =
            if (metrics)
              List(
                MetricExpectation
                  .sum[Long]("messaging.client.consumed.messages")
                  .exactlyPoints(PointExpectation.numeric(1L).attributesExact(attributes("poll"))),
                MetricExpectation
                  .histogram("messaging.process.duration")
                  .exactlyPoints(PointExpectation.histogram.count(1).attributesExact(attributes("process"))),
                MetricExpectation
                  .histogram("messaging.client.operation.duration")
                  .exactlyPoints(
                    PointExpectation.histogram
                      .count(1)
                      .attributesExact(
                        attributes("commit") +
                          Attribute("messaging.operation.type", "settle")
                      )
                  )
              )
            else Nil
          MetricExpectations.checkAll(data, expected) match {
            case Right(_)     => ()
            case Left(errors) => fail(MetricExpectations.format(errors))
          }
        }
      }
    }
  }

  test("disabled consumer metrics bypass low-level metadata resolution") {
    OtelJavaTestkit.inMemory[IO]().use { kit =>
      implicit val tp: TracerProvider[IO] = kit.tracerProvider
      implicit val mp: MeterProvider[IO] = kit.meterProvider
      implicit val cm: ContextManager[IO] = kit.contextManager
      val metadata = new ConsumerMetadata.Provider[IO] {
        def get: IO[ConsumerMetadata] = IO.raiseError(new IllegalStateException("unexpected metadata"))
      }
      for {
        calls <- Ref.of[IO, Int](0)
        telemetry <- KafkaTelemetry.create[IO](
          KafkaTelemetry.Config
            .default(KafkaMetrics.Config.default[IO](IO.raiseError[Unit](_)))
            .withoutTracing
            .withMetrics(
              KafkaMetrics.Config
                .default[IO](IO.raiseError[Unit](_))
                .withoutProcessing
                .withoutCommits
                .withoutDeliveryCounts
            )
        )
        operations = telemetry.consumerTelemetry(metadata)
        record = ConsumerRecord("orders", 0, 1L, "key", "value")
        records = fs2.Chunk.singleton(record)
        _ <- operations.process(record)(calls.update(_ + 1))
        _ <- operations.processBatch(records)(calls.update(_ + 1))
        _ <- operations.receive(records)(calls.update(_ + 1))
        _ <- operations.commitOffsets(
          Map(
            new org.apache.kafka.common.TopicPartition("orders", 0) ->
              new org.apache.kafka.clients.consumer.OffsetAndMetadata(2L)
          )
        )(calls.update(_ + 1))
        count <- calls.get
        spans <- kit.finishedSpans
        data <- kit.collectMetrics
      } yield {
        assertEquals(count, 4)
        assertExpected(spans, TraceForestExpectation.empty)
        assertEquals(MetricExpectations.checkAll(data, Nil), Right(()))
      }
    }
  }

}
