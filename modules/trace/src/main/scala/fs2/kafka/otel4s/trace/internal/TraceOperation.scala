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

import cats.effect.{Concurrent, Ref, Resource}
import cats.effect.syntax.all._
import cats.syntax.all._
import fs2.kafka.otel4s.internal._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.trace.{Span, SpanBuilder, SpanFinalizer}

private[otel4s] object TraceOperation {
  def observer[F[_]: Concurrent: ContextManager, A](
      builder: SpanBuilder[F],
      finalization: SpanFinalizer.Strategy
  ): OperationObserver[F, A] = resultObserver(builder, finalization, (_: A) => Attributes.empty)

  def resultObserver[F[_]: Concurrent: ContextManager, A](
      builder: SpanBuilder[F],
      finalization: SpanFinalizer.Strategy,
      onSuccess: A => Attributes
  ): OperationObserver[F, A] = new OperationObserver[F, A] {
    def start(time: OperationStart): Resource[F, ObservedOperation[F, A]] =
      Resource.eval(Ref.of[F, Boolean](false)).flatMap { ended =>
        Resource
          .makeCase(
            builder
              .withStartTimestamp(time.epoch)
              .withFinalizationStrategy(SpanFinalizer.Strategy.empty)
              .build
              .startUnmanagedHandle
          ) { (handle, outcome) =>
            ended.getAndSet(true).flatMap {
              case true  => Concurrent[F].unit
              case false => applyFinalization(handle.span, finalization, outcome).guarantee(handle.complete(outcome))
            }
          }
          .evalMap { handle =>
            handle.trace(ContextManager[F].captureScope).map { restore =>
              ObservedOperation[F, A](
                restore,
                completion =>
                  ended.getAndSet(true).flatMap {
                    case true  => Concurrent[F].unit
                    case false =>
                      Concurrent[F].unit
                        .flatMap { _ =>
                          completion.result.traverse_(value => handle.span.addAttributes(onSuccess(value))) *>
                            applyFinalization(handle.span, finalization, completion.outcome)
                        }
                        .guarantee(handle.complete(completion.outcome, completion.time.end))
                  }
              )
            }
          }
      }
  }

  private def applyFinalization[F[_]: Concurrent](
      span: Span[F],
      strategy: SpanFinalizer.Strategy,
      outcome: Resource.ExitCase
  ): F[Unit] =
    Concurrent[F].unit.flatMap { _ =>
      if (span.backend.meta.isEnabled) strategy.lift(outcome).traverse_(_.applyTo(span))
      else Concurrent[F].unit
    }
}
