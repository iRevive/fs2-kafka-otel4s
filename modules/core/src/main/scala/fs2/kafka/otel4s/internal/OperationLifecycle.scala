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

package fs2.kafka.otel4s.internal

import cats.effect.kernel.{Clock, Concurrent, Outcome, Ref, Resource}
import cats.effect.kernel.syntax.all._
import cats.syntax.all._

/** Owns regular and deferred operations without depending on either telemetry signal.
  *
  * Start time is captured before observer acquisition. Completion freezes the end time, outcome and successful result
  * before recording either signal, then releases observer resources in the operation scope.
  *
  * A deferred operation transfers ownership to its returned effect after successful submission. Each evaluation of that
  * effect still runs the original acknowledgment; the first terminal outcome alone owns completion and release. An
  * abandoned acknowledgment deliberately retains ownership: there is no background evaluation or invented outcome.
  */
private[otel4s] object OperationLifecycle {

  def run[F[_]: Concurrent: Clock, A](observer: OperationObserver[F, A])(fa: F[A]): F[A] =
    Concurrent[F].uncancelable { poll =>
      OperationStart.capture[F].flatMap { start =>
        observer.start(start).allocatedCase.flatMap { case (observed, release) =>
          observed.run(poll(fa).guaranteeCase(outcome => finish(start, observed, release, outcome)))
        }
      }
    }

  def deferred[F[_]: Concurrent: Clock, A](observer: OperationObserver[F, A])(submit: F[F[A]]): F[F[A]] =
    Concurrent[F].uncancelable { poll =>
      OperationStart.capture[F].flatMap { start =>
        Ref.of[F, Boolean](false).flatMap { finished =>
          observer.start(start).allocatedCase.flatMap { case (observed, release) =>
            def complete(outcome: Outcome[F, Throwable, A]): F[Unit] =
              finished.getAndSet(true).flatMap {
                case true  => Concurrent[F].unit
                case false => finish(start, observed, release, outcome)
              }

            observed.run(
              poll(submit)
                .guaranteeCase {
                  case Outcome.Succeeded(_) => Concurrent[F].unit
                  case Outcome.Errored(e)   => complete(Outcome.Errored(e))
                  case Outcome.Canceled()   => complete(Outcome.Canceled())
                }
                .map { await =>
                  observed.run(await.guaranteeCase(complete))
                }
            )
          }
        }
      }
    }

  private def finish[F[_]: Concurrent: Clock, A](
      start: OperationStart,
      observed: ObservedOperation[F, A],
      release: Resource.ExitCase => F[Unit],
      outcome: Outcome[F, Throwable, A]
  ): F[Unit] = {
    val exit = Resource.ExitCase.fromOutcome(outcome)
    val result = outcome match {
      case Outcome.Succeeded(value) => value.map(a => Some(a): Option[A])
      case _                        => Concurrent[F].pure(Option.empty[A])
    }
    (for {
      time <- start.finish[F]
      value <- result
      _ <- observed.complete(OperationCompletion(time, exit, value))
    } yield ()).guarantee(release(exit))
  }
}
