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

package fs2.kafka.otel4s.trace.internal

import cats.effect.Temporal
import cats.syntax.all._
import fs2.kafka._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.instances._
import fs2.kafka.otel4s.trace._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.trace._

/** Prepares producer tracing and propagation without submitting records or owning acknowledgment execution. */
private[otel4s] final class ProducerTracing[F[_]: Temporal: Tracer: ContextManager](
    metadata: ProducerMetadata.Provider[F],
    config: KafkaTracer.Config
) {
  def injectHeaders[K, V](record: ProducerRecord[K, V]): F[ProducerRecord[K, V]] =
    Tracer[F]
      .extractSpanContext(record.headers)
      .flatMap {
        // if the record headers already have propagated span details, we don't need to inject anything
        case Some(_) =>
          Temporal[F].pure(record)

        case None =>
          Tracer[F].propagate(record.headers).map(record.withHeaders)
      }

  def injectHeaders[K, V](records: ProducerRecords[K, V]): F[ProducerRecords[K, V]] =
    records.traverse(record => injectHeaders(record))

  def prepare[K: KafkaMessageKey, V](records: ProducerRecords[K, V]): F[KafkaPreparedSend[F, K, V]] =
    metadata.get.flatMap { resolved =>
      prepareBatch(records, resolved.clientId).flatMap { prepared =>
        val context = Semconv.sendSpanContext(prepared.records, resolved.clientId)
        val injected =
          if (prepared.injectSendSpanContext) injectHeaders(prepared.records)
          else Temporal[F].pure(prepared.records)
        config.sendSpanSetup(context) match {
          case None        => ContextManager[F].captureScope.map(restore => KafkaPreparedSend(injected, None, restore))
          case Some(value) =>
            val builder = prepared.sendLinks.foldLeft(
              Tracer[F]
                .spanBuilder(value.spanName)
                .withSpanKind(prepared.sendKind)
                .addAttributes(
                  Semconv.sendAttributes(context, prepared.records) ++ config.constAttributes ++ value.attributes
                )
            ) { case (builder, (ctx, attributes)) => builder.addLink(ctx, attributes) }
            val observer = TraceOperation.resultObserver[F, ProducerResult[K, V]](
              builder,
              value.finalizationStrategy,
              result => Semconv.sendResultAttributes(result)
            )
            Temporal[F].pure(KafkaPreparedSend(injected, Some(observer), cats.arrow.FunctionK.id[F]))
        }
      }
    }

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
          Temporal[F].pure(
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
            .withFinalizationStrategy(KafkaTracer.Config.Defaults.spanFinalizationStrategy)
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
          Temporal[F].pure(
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
