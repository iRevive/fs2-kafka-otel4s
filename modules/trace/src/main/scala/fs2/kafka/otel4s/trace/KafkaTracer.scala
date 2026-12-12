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

import cats.effect.{Clock, Concurrent, Resource}
import cats.syntax.functor._
import cats.syntax.semigroup._
import fs2.kafka.{KafkaConsumer, KafkaProducer}
import org.typelevel.otel4s.semconv.attributes.{ErrorAttributes, ServerAttributes}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.trace.{StatusCode, Tracer, TracerProvider}
import fs2.kafka.otel4s.internal.{KafkaObservation, OperationOutcome}
import fs2.kafka.otel4s.KafkaConsumerTelemetry
import org.typelevel.otel4s.{Attribute, Attributes}

/** A [[KafkaTracer]] is created from an otel4s [[org.typelevel.otel4s.trace.TracerProvider]] using an instrumentation
  * scope managed entirely by this library. The tracing behavior can be customized with [[KafkaTracer.Config]] while
  * keeping the instrumentation identity stable.
  *
  * See the OpenTelemetry messaging and Kafka semantic conventions:
  *
  * @see
  *   [[https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/]]
  *
  * @see
  *   [[https://opentelemetry.io/docs/specs/semconv/messaging/kafka/]]
  */
trait KafkaTracer[F[_]] {

  /** Creates a producer-bound tracing handle.
    *
    * The handle captures static producer metadata such as `client.id` from the producer itself and traces the
    * producer's standard two-stage `produce` operations. See [[TracedKafkaProducer]] for the single-record and batch
    * span model, propagated-context handling, and the effect of explicit header injection.
    */
  def producer[K: KafkaMessageKey, V](
      producer: KafkaProducer.WithSettings[F, K, V]
  ): TracedKafkaProducer[F, K, V]

  /** Creates a consumer-bound tracing handle.
    *
    * The handle captures static consumer metadata such as `client.id` and `group.id` from the consumer itself while
    * keeping `receive` and `process` tracing explicit.
    */
  def consumer[K: KafkaMessageKey, V](
      consumer: KafkaConsumer[F, K, V]
  ): TracedKafkaConsumer[F, K, V]

  /** Creates producer tracing operations using the supplied metadata provider. */
  def producerSpans(metadata: ProducerMetadata.Provider[F]): ProducerSpans[F]

  /** Creates consumer tracing operations using the supplied metadata provider.
    *
    * Use metadata from the consumer that produced the offsets when batching commits through the returned handle.
    */
  def consumerSpans(metadata: ConsumerMetadata.Provider[F]): ConsumerSpans[F]

}

object KafkaTracer {

  /** Configuration for [[KafkaTracer]].
    *
    * Constant attributes configured here are attached to every span emitted by the library. Kafka client metadata
    * derived from a bound `KafkaProducer` or `KafkaConsumer` is intentionally not configured here. Consumer operation
    * handles can also receive an explicit [[ConsumerMetadata]] snapshot.
    */
  sealed trait Config {

    private[otel4s] def tracerName: String
    private[otel4s] def constAttributes: Attributes
    private[otel4s] def batchSpanMode: BatchSpanMode
    private[otel4s] def sendSpanSetup: SendSpanContext => Option[Config.SpanSetup.Send]
    private[otel4s] def receiveSpanSetup: ReceiveSpanContext => Option[Config.SpanSetup.Receive]
    private[otel4s] def processSpanSetup: ProcessSpanContext => Option[Config.SpanSetup.Process]
    private[otel4s] def batchProcessSpanSetup: BatchProcessSpanContext => Option[Config.SpanSetup.Process]
    private[otel4s] def commitSpanSetup: CommitSpanContext => Option[Config.SpanSetup.Commit]

    /** Replaces the constant attributes attached to every span emitted by this library.
      *
      * When these attributes use the same keys as metadata derived from a bound client or supplied in an explicit
      * consumer metadata snapshot, the configured values take precedence.
      */
    def withConstAttributes(attributes: Attributes): Config

    /** Appends constant attributes to every span emitted by this library.
      *
      * When these attributes use the same keys as metadata derived from a bound client or supplied in an explicit
      * consumer metadata snapshot, the configured values take precedence.
      */
    def addConstAttributes(head: Attribute[?], tail: Attribute[?]*): Config

    /** Selects how batches instrument records without recognized trace context in their Kafka headers.
      *
      * [[BatchSpanMode.PerRecordSpans]] creates a dedicated `create` span for every record without trace context.
      * [[BatchSpanMode.SharedSendSpan]] instead injects the batch `send` span's context into those records. Existing
      * valid record trace context is always preserved.
      */
    def withBatchSpanMode(mode: BatchSpanMode): Config

    /** Replaces the function used to derive producer-side `send` span setup from record metadata.
      *
      * This function controls the send span's name, extra attributes, and finalization strategy. It does not control
      * whether the send span is `PRODUCER` or `CLIENT`, which contexts are linked, or whether per-record `create` spans
      * are generated. Return `None` to suppress the send span.
      */
    def withSendSpanSetup(f: SendSpanContext => Option[Config.SpanSetup.Send]): Config

    /** Replaces the function used to derive consumer-side `poll` / `receive` span setup from chunk metadata.
      *
      * Return `None` to suppress the receive span.
      */
    def withReceiveSpanSetup(f: ReceiveSpanContext => Option[Config.SpanSetup.Receive]): Config

    /** Replaces the function used to derive consumer-side single-record `process` span setup from record metadata.
      *
      * Use [[Config.SpanSetup.Process.withRelationship]] to select parenting per record, for example by topic. Return
      * `None` to suppress that single-record process span. For the separate chunk operation, use
      * [[withBatchProcessSpanSetup]].
      */
    def withProcessSpanSetup(f: ProcessSpanContext => Option[Config.SpanSetup.Process]): Config

    /** Replaces setup for the single process span created by [[ConsumerSpans.processBatch]].
      *
      * The context summarizes all records and exposes per-record offset and key only for a singleton chunk. This hook
      * is independent of [[withProcessSpanSetup]], which configures single-record `process` operations. Its
      * [[Config.SpanSetup.Process.relationship]] controls parenting for singleton batches; larger batches remain linked
      * roots.
      */
    def withBatchProcessSpanSetup(f: BatchProcessSpanContext => Option[Config.SpanSetup.Process]): Config

    /** Configures the name, attributes, and finalization strategy of commit spans.
      *
      * Applies to commits made by the consume helpers, [[ConsumerSpans.commitOffsets]], and the
      * `KafkaTracer.consumerSpans(metadata).commitBatchWithin` pipe. Offset-only commit calls have `None` for
      * `recordCount`, `messageKey`, and `offset` in [[CommitSpanContext]] because only commit positions are available.
      * Return `None` to run the commit effect without a span.
      *
      * Commit spans are always roots, independent of the active span.
      */
    def withCommitSpanSetup(f: CommitSpanContext => Option[Config.SpanSetup.Commit]): Config

    /** Suppresses all producer-side `send` spans.
      *
      * Header propagation and `create` spans selected by [[BatchSpanMode]] remain enabled.
      */
    final def withoutSendSpans: Config =
      withSendSpanSetup(_ => None)

    /** Suppresses all consumer-side `poll` / `receive` spans.
      */
    final def withoutReceiveSpans: Config =
      withReceiveSpanSetup(_ => None)

    /** Suppresses all consumer-side `process` spans.
      */
    final def withoutProcessSpans: Config =
      withProcessSpanSetup(_ => None).withBatchProcessSpanSetup(_ => None)

    /** Suppresses all consumer-side `commit` / `settle` spans.
      */
    final def withoutCommitSpans: Config =
      withCommitSpanSetup(_ => None)

    /** Adds `server.address` and, when provided, `server.port` to emitted spans.
      *
      * Use values derived from the logical Kafka broker or service address, not connection-level peer information. For
      * a Kafka `bootstrap.servers` value, use [[withBootstrapServers]]; it uses the first broker and extracts its port
      * when present.
      *
      * @example
      *   {{{
      * val withPort = KafkaTracer.Config.default.withServerAddress("kafka.internal", Some(9092))
      * val socket = KafkaTracer.Config.default.withServerAddress("/run/kafka.sock", None)
      *   }}}
      */
    def withServerAddress(serverAddress: String, serverPort: Option[Int]): Config

    /** Adds the first broker from a Kafka `bootstrap.servers` value to emitted spans.
      *
      * For a `host:port` entry, `server.address` and `server.port` are set separately. If the first entry has no port,
      * only `server.address` is set. Any later comma-separated brokers are ignored.
      *
      * @example
      *   {{{
      * val config = KafkaTracer.Config.default.withBootstrapServers("kafka-1:9092,kafka-2:9092")
      *   }}}
      */
    def withBootstrapServers(bootstrapServers: String): Config =
      Config.parseBootstrapServers(bootstrapServers) match {
        case Some((serverAddress, serverPort)) => withServerAddress(serverAddress, serverPort)
        case None                              => this
      }

  }

  object Config {

    object Defaults {

      val tracerName: String = "fs2.kafka"

      val sendSpanSetup: SendSpanContext => Option[SpanSetup.Send] =
        ctx => Some(SpanSetup.Send("send", Option.when(ctx.topics.size == 1)(ctx.topics.head)))

      val receiveSpanSetup: ReceiveSpanContext => Option[SpanSetup.Receive] =
        ctx => Some(SpanSetup.Receive("poll", Option.when(ctx.topics.size == 1)(ctx.topics.head)))

      val processSpanSetup: ProcessSpanContext => Option[SpanSetup.Process] =
        ctx => Some(SpanSetup.Process("process", Some(ctx.topic)))

      val batchProcessSpanSetup: BatchProcessSpanContext => Option[SpanSetup.Process] =
        ctx => Some(SpanSetup.Process("process", if (ctx.topics.size == 1) Some(ctx.topics.head) else None))

      val commitSpanSetup: CommitSpanContext => Option[SpanSetup.Commit] =
        ctx => Some(SpanSetup.Commit("commit", Option.when(ctx.topics.size == 1)(ctx.topics.head)))

      val spanFinalizationStrategy: SpanFinalization.Strategy = {
        case Resource.ExitCase.Errored(e) =>
          val errorType = OperationOutcome.failureType(e)

          val setStatus = Option(e.getMessage)
            .map(message => SpanFinalization.setStatus(StatusCode.Error, message))
            .getOrElse(SpanFinalization.setStatus(StatusCode.Error))

          SpanFinalization.recordException(e) |+|
            SpanFinalization.addAttribute(ErrorAttributes.ErrorType(errorType)) |+|
            setStatus

        case Resource.ExitCase.Canceled =>
          SpanFinalization.addAttribute(ErrorAttributes.ErrorType(OperationOutcome.canceledErrorType)) |+|
            SpanFinalization.setStatus(StatusCode.Error, "canceled")
      }

    }

    sealed trait SpanSetup {

      /** Final span name passed to the otel4s span builder.
        */
      def spanName: String

      /** Extra attributes attached in addition to fs2-kafka's semantic-convention attributes and configured constant
        * attributes.
        *
        * When duplicate keys exist, these attributes take precedence over both.
        */
      def attributes: Attributes

      /** Finalization strategy applied when building the span.
        */
      def finalizationStrategy: SpanFinalization.Strategy

    }

    object SpanSetup {

      sealed trait Send extends SpanSetup
      object Send {
        def apply(
            spanName: String,
            attributes: Attributes,
            finalizationStrategy: SpanFinalization.Strategy
        ): Send =
          SendImpl(spanName, attributes, finalizationStrategy)

        private[KafkaTracer] def apply(operation: String, topic: Option[String]): Send =
          SendImpl(operationSpanName(operation, topic), Attributes.empty, Defaults.spanFinalizationStrategy)
      }

      sealed trait Receive extends SpanSetup
      object Receive {
        def apply(
            spanName: String,
            attributes: Attributes,
            finalizationStrategy: SpanFinalization.Strategy
        ): Receive =
          ReceiveImpl(spanName, attributes, finalizationStrategy)

        private[KafkaTracer] def apply(operation: String, topic: Option[String]): Receive =
          ReceiveImpl(operationSpanName(operation, topic), Attributes.empty, Defaults.spanFinalizationStrategy)
      }

      sealed trait Process extends SpanSetup {

        /** Relationship to propagated message context. Defaults to [[ProcessSpanRelationship.Link]]. */
        def relationship: ProcessSpanRelationship

        /** Sets parenting for this process span. Multiple-record batches always remain linked roots. */
        def withRelationship(value: ProcessSpanRelationship): Process

      }
      object Process {
        def apply(
            spanName: String,
            attributes: Attributes,
            finalizationStrategy: SpanFinalization.Strategy,
            relationship: ProcessSpanRelationship = ProcessSpanRelationship.Link
        ): Process =
          ProcessImpl(spanName, attributes, finalizationStrategy, relationship)

        private[KafkaTracer] def apply(operation: String, topic: Option[String]): Process =
          apply(operationSpanName(operation, topic), Attributes.empty, Defaults.spanFinalizationStrategy)
      }

      sealed trait Commit extends SpanSetup
      object Commit {
        def apply(
            spanName: String,
            attributes: Attributes,
            finalizationStrategy: SpanFinalization.Strategy
        ): Commit =
          CommitImpl(spanName, attributes, finalizationStrategy)

        private[KafkaTracer] def apply(operation: String, topic: Option[String]): Commit =
          CommitImpl(operationSpanName(operation, topic), Attributes.empty, Defaults.spanFinalizationStrategy)
      }

      private def operationSpanName(operation: String, topic: Option[String]): String =
        topic.fold(operation)(value => s"$operation $value")

      final private case class SendImpl(
          spanName: String,
          attributes: Attributes,
          finalizationStrategy: SpanFinalization.Strategy
      ) extends Send

      final private case class ReceiveImpl(
          spanName: String,
          attributes: Attributes,
          finalizationStrategy: SpanFinalization.Strategy
      ) extends Receive

      final private case class ProcessImpl(
          spanName: String,
          attributes: Attributes,
          finalizationStrategy: SpanFinalization.Strategy,
          relationship: ProcessSpanRelationship
      ) extends Process {

        override def withRelationship(value: ProcessSpanRelationship): Process =
          copy(relationship = value)

      }

      final private case class CommitImpl(
          spanName: String,
          attributes: Attributes,
          finalizationStrategy: SpanFinalization.Strategy
      ) extends Commit

    }

    val default: Config =
      ConfigImpl(
        tracerName = Defaults.tracerName,
        constAttributes = Attributes.empty,
        batchSpanMode = BatchSpanMode.PerRecordSpans,
        sendSpanSetup = Defaults.sendSpanSetup,
        receiveSpanSetup = Defaults.receiveSpanSetup,
        processSpanSetup = Defaults.processSpanSetup,
        batchProcessSpanSetup = Defaults.batchProcessSpanSetup,
        commitSpanSetup = Defaults.commitSpanSetup,
      )

    final private case class ConfigImpl(
        tracerName: String,
        constAttributes: Attributes,
        batchSpanMode: BatchSpanMode,
        sendSpanSetup: SendSpanContext => Option[Config.SpanSetup.Send],
        receiveSpanSetup: ReceiveSpanContext => Option[Config.SpanSetup.Receive],
        processSpanSetup: ProcessSpanContext => Option[Config.SpanSetup.Process],
        batchProcessSpanSetup: BatchProcessSpanContext => Option[Config.SpanSetup.Process],
        commitSpanSetup: CommitSpanContext => Option[Config.SpanSetup.Commit],
    ) extends Config {

      override def withConstAttributes(attributes: Attributes): Config =
        copy(constAttributes = attributes)

      override def addConstAttributes(head: Attribute[?], tail: Attribute[?]*): Config =
        copy(constAttributes = constAttributes + head ++ tail)

      override def withBatchSpanMode(mode: BatchSpanMode): Config =
        copy(batchSpanMode = mode)

      override def withSendSpanSetup(f: SendSpanContext => Option[Config.SpanSetup.Send]): Config =
        copy(sendSpanSetup = f)

      override def withReceiveSpanSetup(f: ReceiveSpanContext => Option[Config.SpanSetup.Receive]): Config =
        copy(receiveSpanSetup = f)

      override def withProcessSpanSetup(f: ProcessSpanContext => Option[Config.SpanSetup.Process]): Config =
        copy(processSpanSetup = f)

      override def withBatchProcessSpanSetup(
          f: BatchProcessSpanContext => Option[Config.SpanSetup.Process]
      ): Config = copy(batchProcessSpanSetup = f)

      override def withCommitSpanSetup(f: CommitSpanContext => Option[Config.SpanSetup.Commit]): Config =
        copy(commitSpanSetup = f)

      override def withServerAddress(serverAddress: String, serverPort: Option[Int]): Config =
        copy(
          constAttributes = constAttributes.filterNot(attribute =>
            attribute.key.name == "server.address" || attribute.key.name == "server.port"
          ) + ServerAttributes.ServerAddress(serverAddress) ++
            ServerAttributes.ServerPort.maybe(serverPort.map(_.toLong))
        )

    }

    private[trace] def parseBootstrapServers(bootstrapServers: String): Option[(String, Option[Int])] = {
      bootstrapServers.split(",").headOption.map(_.trim).filter(_.nonEmpty).map { firstServer =>
        firstServer.split(":") match {
          case Array(host, portStr) =>
            portStr.toIntOption match {
              case Some(port) => (host, Some(port))
              case None       => (firstServer, None)
            }
          case Array(host) => (host, None)
          case _           => (firstServer, None)
        }
      }
    }
  }

  def apply[F[_]](implicit ev: KafkaTracer[F]): KafkaTracer[F] = ev

  /** Creates a no-op [[KafkaTracer]].
    *
    * The returned tracer preserves the traced producer and consumer APIs, but does not emit spans or propagate trace
    * context.
    */
  def noop[F[_]: Concurrent]: KafkaTracer[F] =
    new Noop[F]

  /** Creates a library-managed [[KafkaTracer]] from the implicit otel4s [[org.typelevel.otel4s.trace.TracerProvider]].
    *
    * The returned tracer is not yet bound to a specific Kafka producer. Bind it to a [[fs2.kafka.KafkaProducer]] so the
    * resulting spans can include static client metadata such as `client.id`. If you want to attach logical broker
    * endpoint attributes such as `server.address` and `server.port`, provide them explicitly through
    * [[KafkaTracer.Config.withServerAddress]] or [[KafkaTracer.Config.withBootstrapServers]].
    *
    * Get the implicit context manager and tracer provider from the same otel4s instance. Producer acknowledgments run
    * with the context captured before sending, including the send span, baggage, and custom values, even in another
    * fiber. The caller's context is restored after success, failure, or cancellation.
    */
  def create[F[_]: Concurrent: Clock: TracerProvider: ContextManager](
      config: Config
  ): F[KafkaTracer[F]] =
    instrumented(config, KafkaObservation.noop[F]).widen[KafkaTracer[F]]

  private[otel4s] trait Instrumented[F[_]] extends KafkaTracer[F] {
    def consumerTelemetry[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): KafkaConsumerTelemetry[F, K, V]
  }

  private[otel4s] def instrumented[F[_]: Concurrent: Clock: TracerProvider: ContextManager](
      config: Config,
      observation: KafkaObservation[F]
  ): F[Instrumented[F]] =
    TracerProvider[F].tracer(config.tracerName).withVersion(BuildInfo.version).get.map { tracer =>
      implicit val t: Tracer[F] = tracer
      new Impl[F](config, observation)
    }

  /** Creates a library-managed [[KafkaTracer]] from the implicit otel4s [[org.typelevel.otel4s.trace.TracerProvider]].
    *
    * The returned tracer is not yet bound to a specific Kafka producer. Bind it to a [[fs2.kafka.KafkaProducer]] so the
    * resulting spans can include static client metadata such as `client.id`. If you want to attach logical broker
    * endpoint attributes such as `server.address` and `server.port`, provide them explicitly through
    * [[KafkaTracer.Config.withServerAddress]] or [[KafkaTracer.Config.withBootstrapServers]].
    *
    * Get the implicit context manager and tracer provider from the same otel4s instance. See [[create]] for how
    * producer acknowledgments preserve context.
    */
  def resource[F[_]: Concurrent: Clock: TracerProvider: ContextManager](
      config: Config
  ): Resource[F, KafkaTracer[F]] =
    Resource.eval(create(config))

  final private class Impl[F[_]: Concurrent: Clock: Tracer: ContextManager](
      config: Config,
      observation: KafkaObservation[F]
  ) extends Instrumented[F] {
    def consumerTelemetry[K: KafkaMessageKey, V](consumer: KafkaConsumer[F, K, V]): KafkaConsumerTelemetry[F, K, V] =
      new TracedKafkaConsumer.Impl[F, K, V](consumer, config, observation).telemetry

    override def producer[K: KafkaMessageKey, V](
        producer: KafkaProducer.WithSettings[F, K, V]
    ): TracedKafkaProducer[F, K, V] =
      new TracedKafkaProducer.Impl[F, K, V](
        producer,
        config,
        observation
      )

    override def consumer[K: KafkaMessageKey, V](
        consumer: KafkaConsumer[F, K, V]
    ): TracedKafkaConsumer[F, K, V] =
      new TracedKafkaConsumer.Impl[F, K, V](
        consumer,
        config,
        observation
      )

    override def producerSpans(metadata: ProducerMetadata.Provider[F]): ProducerSpans[F] =
      ProducerSpans[F](metadata, config, observation)

    override def consumerSpans(metadata: ConsumerMetadata.Provider[F]): ConsumerSpans[F] =
      ConsumerSpans[F](metadata, config, observation)

  }

  final private class Noop[F[_]: Concurrent] extends KafkaTracer[F] {

    override def producer[K: KafkaMessageKey, V](
        producer: KafkaProducer.WithSettings[F, K, V]
    ): TracedKafkaProducer[F, K, V] =
      TracedKafkaProducer.noop(producer)

    override def consumer[K: KafkaMessageKey, V](
        consumer: KafkaConsumer[F, K, V]
    ): TracedKafkaConsumer[F, K, V] =
      TracedKafkaConsumer.noop(consumer)

    override def producerSpans(metadata: ProducerMetadata.Provider[F]): ProducerSpans[F] =
      ProducerSpans.noop[F]

    override def consumerSpans(metadata: ConsumerMetadata.Provider[F]): ConsumerSpans[F] =
      ConsumerSpans.noop[F]

  }

}
