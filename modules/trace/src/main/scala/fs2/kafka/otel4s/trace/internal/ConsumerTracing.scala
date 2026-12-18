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
import fs2.Chunk
import fs2.kafka.ConsumerRecord
import fs2.kafka.otel4s.internal.OperationObserver
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.trace.instances._
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.otel4s.trace.{SpanBuilder, SpanContext, SpanKind, Tracer}
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.context.ContextManager

/** Builds consumer span observers. Metadata resolution, delivery counting, and execution belong to the caller. */
private[otel4s] final class ConsumerTracing[F[_]: Temporal: Tracer: ContextManager](config: KafkaTracer.Config) {
  private def prepare[A, S <: KafkaTracer.Config.SpanSetup](setup: Option[S])(
      builder: S => F[SpanBuilder[F]]
  ): F[Option[OperationObserver[F, A]]] =
    setup.traverse(value => builder(value).map(span => TraceOperation.observer[F, A](span, value.finalizationStrategy)))

  def receive[K: KafkaMessageKey, V, A](
      records: Chunk[ConsumerRecord[K, V]],
      resolved: ConsumerMetadata
  ): F[Option[OperationObserver[F, A]]] = {
    val context = Semconv.receiveSpanContext(records, resolved.clientId, resolved.groupId)
    prepare[A, KafkaTracer.Config.SpanSetup.Receive](config.receiveSpanSetup(context)) { value =>
      recordTraceContextLinks(records.toList).map { links =>
        links.foldLeft(
          Tracer[F]
            .spanBuilder(value.spanName)
            .root
            .withSpanKind(SpanKind.Client)
            .addAttributes(Semconv.receiveAttributes(context, records) ++ config.constAttributes ++ value.attributes)
        ) { case (builder, (ctx, attributes)) => builder.addLink(ctx, attributes) }
      }
    }
  }

  def process[K: KafkaMessageKey, V, A](
      record: ConsumerRecord[K, V],
      resolved: ConsumerMetadata
  ): F[Option[OperationObserver[F, A]]] = {
    val context = Semconv.processSpanContext(record, resolved.clientId, resolved.groupId)
    prepare[A, KafkaTracer.Config.SpanSetup.Process](config.processSpanSetup(context)) { value =>
      processSpanBuilder(value, record :: Nil).map(
        _.withSpanKind(SpanKind.Consumer)
          .addAttributes(Semconv.processAttributes(context, record) ++ config.constAttributes ++ value.attributes)
      )
    }
  }

  def processBatch[K: KafkaMessageKey, V, A](
      records: Chunk[ConsumerRecord[K, V]],
      resolved: ConsumerMetadata
  ): F[Option[OperationObserver[F, A]]] = {
    val context = Semconv.batchProcessSpanContext(records, resolved.clientId, resolved.groupId)
    prepare[A, KafkaTracer.Config.SpanSetup.Process](config.batchProcessSpanSetup(context)) { value =>
      processSpanBuilder(value, records.toList).map(
        _.withSpanKind(SpanKind.Consumer)
          .addAttributes(Semconv.batchProcessAttributes(context, records) ++ config.constAttributes ++ value.attributes)
      )
    }
  }

  def commit[K: KafkaMessageKey, V, A](
      records: Chunk[ConsumerRecord[K, V]],
      resolved: ConsumerMetadata
  ): F[Option[OperationObserver[F, A]]] = {
    val context = Semconv.commitSpanContext(records, resolved.clientId, resolved.groupId)
    prepare[A, KafkaTracer.Config.SpanSetup.Commit](config.commitSpanSetup(context)) { value =>
      Temporal[F].pure(
        Tracer[F]
          .spanBuilder(value.spanName)
          .root
          .withSpanKind(SpanKind.Client)
          .addAttributes(Semconv.commitAttributes(context, records) ++ config.constAttributes ++ value.attributes)
      )
    }
  }

  def commitOffsets[A](
      offsets: Map[TopicPartition, OffsetAndMetadata],
      resolved: ConsumerMetadata
  ): F[Option[OperationObserver[F, A]]] = {
    val context = Semconv.offsetCommitSpanContext(offsets, resolved.clientId, resolved.groupId)
    prepare[A, KafkaTracer.Config.SpanSetup.Commit](config.commitSpanSetup(context)) { value =>
      Temporal[F].pure(
        Tracer[F]
          .spanBuilder(value.spanName)
          .root
          .withSpanKind(SpanKind.Client)
          .addAttributes(Semconv.offsetCommitAttributes(context, offsets) ++ config.constAttributes ++ value.attributes)
      )
    }
  }

  private def processSpanBuilder[K: KafkaMessageKey, V](
      setup: KafkaTracer.Config.SpanSetup.Process,
      records: List[ConsumerRecord[K, V]]
  ): F[SpanBuilder[F]] =
    for {
      ambient <- Tracer[F].currentSpanContext
      links <- recordTraceContextLinks(records)
    } yield {
      val linked = links.foldLeft(Tracer[F].spanBuilder(setup.spanName).root) { case (builder, (context, attributes)) =>
        builder.addLink(context, attributes)
      }
      if (setup.relationship == ProcessSpanRelationship.ParentFromRecord && records.size == 1)
        links.headOption.fold(linked) { case (parent, _) =>
          val parented = linked.withParent(parent)
          ambient
            .filter { context =>
              context.isValid && (context.traceId != parent.traceId || context.spanId != parent.spanId)
            }
            .fold(parented)(context => parented.addLink(context))
        }
      else linked
    }

  private def recordTraceContextLinks[K: KafkaMessageKey, V](
      records: Iterable[ConsumerRecord[K, V]]
  ): F[List[(SpanContext, Attributes)]] =
    records.toList.flatTraverse { record =>
      Tracer[F]
        .extractSpanContext(record.headers)
        .map(_.tupleRight(Semconv.receiveLinkAttributes(record)).toList)
    }

}
