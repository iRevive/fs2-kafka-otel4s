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

import cats.~>
import cats.effect.kernel.{Concurrent, Outcome, Ref, Resource}
import cats.effect.kernel.syntax.all._
import cats.syntax.all._

/** An operation's execution scope and successful-result annotation. Resource release owns finalization.
  *
  * The scope must restore the caller's context on every exit. It is also applied to annotation and resource release. No
  * signal implementation may evaluate the business effect itself.
  */
private[otel4s] final case class OperationScope[F[_], A](run: F ~> F, onSuccess: A => F[Unit])

/** Owns regular and deferred operations without depending on either telemetry signal.
  *
  * A deferred operation transfers ownership to its returned effect after successful submission. Each evaluation of that
  * effect still runs the original acknowledgment; the first terminal outcome alone owns annotation and release. An
  * abandoned acknowledgment deliberately retains ownership: there is no background evaluation or invented outcome.
  */
private[otel4s] object OperationLifecycle {

  def run[F[_]: Concurrent, A](resource: Resource[F, OperationScope[F, A]])(fa: => F[A]): F[A] =
    Concurrent[F].uncancelable { poll =>
      resource.allocatedCase.flatMap { case (scope, release) =>
        scope.run(poll(Concurrent[F].unit.flatMap(_ => fa)).guaranteeCase(outcome => finish(scope, release, outcome)))
      }
    }

  def deferred[F[_]: Concurrent, A](resource: Resource[F, OperationScope[F, A]])(submit: => F[F[A]]): F[F[A]] =
    Concurrent[F].uncancelable { poll =>
      Ref.of[F, Boolean](false).flatMap { finished =>
        resource.allocatedCase.flatMap { case (scope, release) =>
          def complete(outcome: Outcome[F, Throwable, A]): F[Unit] =
            finished.getAndSet(true).flatMap {
              case true  => Concurrent[F].unit
              case false => finish(scope, release, outcome)
            }

          scope.run(
            poll(Concurrent[F].unit.flatMap(_ => submit))
              .guaranteeCase {
                case Outcome.Succeeded(_) => Concurrent[F].unit
                case Outcome.Errored(e)   => complete(Outcome.Errored(e))
                case Outcome.Canceled()   => complete(Outcome.Canceled())
              }
              .map { await =>
                scope.run(await.guaranteeCase(complete))
              }
          )
        }
      }
    }

  private def finish[F[_]: Concurrent, A](
      scope: OperationScope[F, A],
      release: Resource.ExitCase => F[Unit],
      outcome: Outcome[F, Throwable, A]
  ): F[Unit] =
    outcome match {
      case Outcome.Succeeded(result) =>
        result.flatMap(scope.onSuccess).guarantee(release(Resource.ExitCase.Succeeded))
      case Outcome.Errored(e) => release(Resource.ExitCase.Errored(e))
      case Outcome.Canceled() => release(Resource.ExitCase.Canceled)
    }

}
