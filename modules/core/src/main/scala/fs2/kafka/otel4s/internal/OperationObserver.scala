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
import cats.effect.kernel.{Clock, Concurrent, Ref, Resource}
import cats.effect.kernel.syntax.all._
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** An epoch anchor and monotonic start, captured once for all signals observing an operation. */
private[otel4s] final case class OperationStart(epoch: FiniteDuration, monotonic: FiniteDuration) {
  def finish[F[_]: Clock]: F[OperationTime] =
    Clock[F].applicative.map(Clock[F].monotonic)(now => OperationTime(epoch, now - monotonic))
}

private[otel4s] object OperationStart {
  def capture[F[_]: Clock]: F[OperationStart] =
    Clock[F].applicative.map2(Clock[F].realTime, Clock[F].monotonic)(OperationStart.apply)
}

/** End time is derived from monotonic elapsed time, so wall-clock corrections do not change operation duration. */
private[otel4s] final case class OperationTime(start: FiniteDuration, elapsed: FiniteDuration) {
  def end: FiniteDuration = start + elapsed
}

/** The business outcome, successful result (when available), and timing frozen before signal recording starts. */
private[otel4s] final case class OperationCompletion[A](
    time: OperationTime,
    outcome: Resource.ExitCase,
    result: Option[A]
)

/** Default library classification shared by signals; custom span finalizers can still override trace presentation. */
private[otel4s] object OperationOutcome {
  val canceledErrorType: String = "canceled"

  def failureType(error: Throwable): String =
    Option(error.getClass.getCanonicalName).getOrElse(error.getClass.getName)

  def errorType(outcome: Resource.ExitCase): Option[String] = outcome match {
    case Resource.ExitCase.Succeeded      => None
    case Resource.ExitCase.Errored(error) => Some(failureType(error))
    case Resource.ExitCase.Canceled       => Some(canceledErrorType)
  }
}

/** Acquired signal state. Resource cleanup must also handle acquisition failure before completion is delivered. */
private[otel4s] final case class ObservedOperation[F[_], A](
    run: F ~> F,
    complete: OperationCompletion[A] => F[Unit]
)

/** Internal signal protocol. A single lifecycle runner, rather than each observer, executes the business effect. */
private[otel4s] trait OperationObserver[F[_], A] { self =>
  def start(time: OperationStart): Resource[F, ObservedOperation[F, A]]

  /** Acquire the other observer within this observer's scope. Complete in reverse order so a trace observer can enclose
    * metric recording (including exemplar capture) before ending its span. Attempt both completions even when one
    * fails. Resource acquisition/release retain the normal Resource unwinding guarantees.
    */
  final def followedBy(other: OperationObserver[F, A])(implicit F: Concurrent[F]): OperationObserver[F, A] =
    new OperationObserver[F, A] {
      def start(time: OperationStart): Resource[F, ObservedOperation[F, A]] =
        self.start(time).flatMap { outer =>
          other.start(time).mapK(outer.run).map { inner =>
            ObservedOperation(
              outer.run.compose(inner.run),
              completion =>
                F.unit
                  .flatMap(_ => inner.complete(completion))
                  .guarantee(F.unit.flatMap(_ => outer.complete(completion)))
            )
          }
        }
    }
}

private[otel4s] object OperationObserver {

  /** Adapt timed observers to the same regular/deferred ownership machinery used by tracing. The successful-result
    * callback only stores the value; all signal annotation and recording happen after the shared end is captured. Each
    * resource allocation gets its own timestamps and successful-result slot. Deferred completion remains governed by
    * OperationLifecycle's atomic terminal claim, with no background acknowledgment evaluation.
    */
  def resource[F[_]: Concurrent: Clock, A](observer: OperationObserver[F, A]): Resource[F, OperationScope[F, A]] =
    Resource.eval(OperationStart.capture[F]).flatMap { start =>
      observer.start(start).flatMap { observed =>
        Resource
          .makeCase(Ref.of[F, Option[A]](None)) { (result, outcome) =>
            for {
              time <- start.finish[F]
              value <- result.get
              _ <- observed.complete(OperationCompletion(time, outcome, value))
            } yield ()
          }
          .map { result =>
            OperationScope(observed.run, value => result.set(Some(value)))
          }
      }
    }
}
