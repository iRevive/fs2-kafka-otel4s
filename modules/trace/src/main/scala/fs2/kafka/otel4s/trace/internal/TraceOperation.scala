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

import cats.effect.{Concurrent, Resource}
import cats.effect.syntax.all._
import cats.syntax.all._
import fs2.kafka.otel4s.internal._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.trace.{SpanBuilder, SpanFinalizer}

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
      Resource
        .makeCase(
          builder
            .withStartTimestamp(time.epoch)
            .withFinalizationStrategy(finalization)
            .build
            .startUnmanagedHandle
        )((handle, outcome) => handle.complete(outcome))
        .evalMap { handle =>
          handle.trace(ContextManager[F].captureScope).map { restore =>
            ObservedOperation[F, A](
              restore,
              completion =>
                completion.result
                  .traverse_(value => handle.span.addAttributes(onSuccess(value)))
                  .guarantee(handle.complete(completion.outcome, completion.time.end))
            )
          }
        }
  }
}
