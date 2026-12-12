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
import cats.syntax.all._
import fs2.kafka._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.instances._
import fs2.kafka.otel4s.trace.internal.{Semconv, TraceOperation}
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.trace._

/** Configured producer tracing operations independent of a live Kafka producer.
  *
  * Uses the same span policy, batch mode, header preservation, and result attributes as [[TracedKafkaProducer]].
  * Suppressing send spans retains header propagation and configured per-record create spans. A noop handle calls the
  * callback directly without propagation or metadata lookup.
  */
sealed trait ProducerSpans[F[_]] {

  /** Prepares records and submits them through `send`, which must publish the supplied prepared records.
    *
    * The outer effect submits records; the returned acknowledgment effect completes and finalizes the send span.
    * Evaluate both stages, normally with `.flatten`. Abandoning the acknowledgment effect leaves the send span open.
    * Delaying acknowledgment evaluation includes that delay in the send duration. Repeated or concurrent evaluation
    * still runs the original acknowledgment effect each time; only its first terminal outcome annotates and finalizes
    * the send span. Canceling an acknowledgment does not establish whether Kafka accepted the records. Empty input
    * still calls `send`, without creating spans or resolving metadata. Each invocation resolves metadata through the
    * supplied provider. Generated create spans cover each record's preparation and header injection, ending before
    * submission; their contexts remain available for propagation and send links. Transaction orchestration belongs to
    * the caller or [[TracedKafkaProducer]].
    *
    * For nonempty input, acknowledgment and its finalizers run with the context captured before sending: the send span,
    * if enabled, baggage, and custom values. This also works when send spans are disabled or acknowledgment runs in
    * another fiber. The caller's context is restored after success, failure, or cancellation. Empty inputs and noop
    * handles skip context capture.
    *
    * Repeated or concurrent evaluation of the same acknowledgment runs the underlying effect each time. The first
    * completion finalizes the send span; each evaluation retains its own result, error, or cancellation. Concurrent
    * successful evaluations may add result attributes before the span ends.
    */
  def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

}

private[trace] object ProducerSpans {

  def apply[F[_]: Concurrent: Clock: Tracer: ContextManager](
      metadata: ProducerMetadata.Provider[F],
      config: KafkaTracer.Config,
      observation: KafkaObservation[F],
      tracingEnabled: Boolean
  ): Impl[F] = new Impl(metadata, config, observation, tracingEnabled)

  def noop[F[_]]: ProducerSpans[F] = new Noop[F]

  private final class Noop[F[_]] extends ProducerSpans[F] {
    override def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] = send(records)
  }

  private[trace] final class Impl[F[_]: Concurrent: Clock: Tracer: ContextManager](
      metadata: ProducerMetadata.Provider[F],
      config: KafkaTracer.Config,
      observation: KafkaObservation[F],
      tracingEnabled: Boolean
  ) extends ProducerSpans[F] {

    private[trace] def injectHeaders[K, V](record: ProducerRecord[K, V]): F[ProducerRecord[K, V]] =
      Tracer[F]
        .extractSpanContext(record.headers)
        .flatMap {
          // if the record headers already have propagated span details, we don't need to inject anything
          case Some(_) =>
            Concurrent[F].pure(record)

          case None =>
            Tracer[F].propagate(record.headers).map(record.withHeaders)
        }

    private[trace] def injectHeaders[K, V](records: ProducerRecords[K, V]): F[ProducerRecords[K, V]] =
      records.traverse(record => injectHeaders(record))

    override def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] =
      if (records.isEmpty) send(records)
      else if (!tracingEnabled) {
        if (!observation.enabled(KafkaOperation.Send)) send(records)
        else
          OperationLifecycle.deferred(
            OperationObserver.resource(
              observation.observer[ProducerResult[K, V]](KafkaOperation.Send, KafkaRecordMetadata.producer(records))
            )
          )(send(records))
      } else
        metadata.get.flatMap { resolved =>
          prepareBatch(records, resolved.clientId).flatMap { prepared =>
            val context = Semconv.sendSpanContext(prepared.records, resolved.clientId)
            val setup = config.sendSpanSetup(context)
            val metricObserver =
              observation.observer[ProducerResult[K, V]](KafkaOperation.Send, KafkaRecordMetadata.producer(records))
            setup match {
              case None if !observation.enabled(KafkaOperation.Send) =>
                ContextManager[F].captureScope.flatMap(restore => producePrepared(prepared)(send).map(restore(_)))
              case None =>
                val scoped = new OperationObserver[F, ProducerResult[K, V]] {
                  def start(time: OperationStart): Resource[F, ObservedOperation[F, ProducerResult[K, V]]] =
                    Resource
                      .eval(ContextManager[F].captureScope)
                      .map(restore => ObservedOperation(restore, _ => Concurrent[F].unit))
                }
                OperationLifecycle.deferred(OperationObserver.resource(scoped.followedBy(metricObserver)))(
                  producePrepared(prepared)(send)
                )
              case Some(value) =>
                val builder = prepared.sendLinks.foldLeft(
                  Tracer[F]
                    .spanBuilder(value.spanName)
                    .withSpanKind(prepared.sendKind)
                    .addAttributes(
                      Semconv.sendAttributes(context, prepared.records) ++ config.constAttributes ++ value.attributes
                    )
                ) { case (builder, (ctx, attributes)) => builder.addLink(ctx, attributes) }
                // Result annotation uses the same span but runs only for the winning successful completion.
                val enriched = TraceOperation.resultObserver[F, ProducerResult[K, V]](
                  builder,
                  value.finalizationStrategy,
                  result => Semconv.sendResultAttributes(result)
                )
                OperationLifecycle.deferred(OperationObserver.resource(enriched.followedBy(metricObserver)))(
                  producePrepared(prepared)(send)
                )
            }
          }
        }

    private def producePrepared[K, V](prepared: PreparedBatch[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] =
      if (prepared.injectSendSpanContext)
        prepared.records
          .traverse(record => injectHeaders(record))
          .flatMap(record => send(record))
      else
        send(prepared.records)

    /** @param needsSendSpanContextInjection - whether this record needs the eventual `send` span's trace context injected.
      *
      * `true` means the record has no recognized trace context and no dedicated `create` span was synthesized.
      *
      * `false` means the record headers already contain trace context, either from the caller or from a synthesized
      * `create` span during batch preparation.
      */
    private case class PreparedRecord[K, V](
        record: ProducerRecord[K, V],
        needsSendSpanContextInjection: Boolean,
        sendLink: Option[(SpanContext, Attributes)]
    )

    private case class PreparedBatch[K, V](
        records: ProducerRecords[K, V],
        sendKind: SpanKind,
        sendLinks: List[(SpanContext, Attributes)],
        injectSendSpanContext: Boolean
    )

    private def prepareRecord[K: KafkaMessageKey, V](
        record: ProducerRecord[K, V],
        createRecordSpan: Boolean,
        clientId: Option[String]
    ): F[PreparedRecord[K, V]] =
      Tracer[F]
        .extractSpanContext(record.headers)
        .flatMap {
          case Some(ctx) =>
            Concurrent[F].pure(
              PreparedRecord(
                record = record,
                needsSendSpanContextInjection = false,
                sendLink = Some(ctx -> Semconv.sendLinkAttributes(record))
              )
            )

          case None if createRecordSpan =>
            Tracer[F]
              .spanBuilder(Semconv.createSpanName(record.topic))
              .withSpanKind(SpanKind.Producer)
              .withFinalizationStrategy(SpanFinalization.toOtel(KafkaTracer.Config.Defaults.spanFinalizationStrategy))
              .addAttributes(
                Semconv.createAttributes(record, clientId) ++ config.constAttributes
              )
              .build
              .resource
              .use { res =>
                res
                  .trace(injectHeaders(record))
                  .map { injected =>
                    PreparedRecord(
                      record = injected,
                      needsSendSpanContextInjection = false,
                      sendLink = Some(res.span.context -> Semconv.sendLinkAttributes(record))
                    )
                  }
              }

          case None =>
            Concurrent[F].pure(
              PreparedRecord(
                record = record,
                needsSendSpanContextInjection = true,
                sendLink = None
              )
            )
        }

    private def prepareBatch[K: KafkaMessageKey, V](
        records: ProducerRecords[K, V],
        clientId: Option[String]
    ): F[PreparedBatch[K, V]] = {
      val useCreateSpans =
        records.size > 1 && config.batchSpanMode == BatchSpanMode.PerRecordSpans

      records.toList
        .traverse(prepareRecord(_, useCreateSpans, clientId))
        .map { prepared =>
          val injectSendSpanContext = prepared.exists(_.needsSendSpanContextInjection)

          PreparedBatch(
            records = ProducerRecords(prepared.map(_.record)),
            sendKind = if (injectSendSpanContext) SpanKind.Producer else SpanKind.Client,
            sendLinks = prepared.flatMap(_.sendLink),
            injectSendSpanContext = injectSendSpanContext
          )
        }
    }
  }

}
