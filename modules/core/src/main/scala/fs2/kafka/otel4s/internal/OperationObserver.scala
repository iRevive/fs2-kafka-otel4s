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

import cats.{Applicative, ~>}
import cats.effect.kernel.{Clock, Concurrent, Resource}
import cats.effect.kernel.syntax.all._
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** An epoch anchor and monotonic start, captured once for all signals observing an operation. */
private[otel4s] final case class OperationStart(epoch: FiniteDuration, monotonic: FiniteDuration) {
  def finish[F[_]: Clock]: F[OperationTime] =
    Clock[F].applicative.map2(Clock[F].realTime, Clock[F].monotonic) { (end, now) =>
      OperationTime(epoch, end, now - monotonic)
    }
}

private[otel4s] object OperationStart {
  def capture[F[_]: Clock]: F[OperationStart] =
    Clock[F].applicative.map2(Clock[F].realTime, Clock[F].monotonic)(OperationStart.apply)
}

/** Wall-clock span boundaries and monotonic elapsed time, frozen before recording either signal. Wall-clock corrections
  * can change the span duration without affecting the metric duration.
  */
private[otel4s] final case class OperationTime(start: FiniteDuration, end: FiniteDuration, elapsed: FiniteDuration)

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

/** Signal state whose completion callback owns finalization. */
private[otel4s] final case class ObservedOperation[F[_], A](
    run: F ~> F,
    complete: OperationCompletion[A] => F[Unit]
)

/** Internal signal protocol. A single lifecycle runner, rather than each observer, executes the business effect. */
private[otel4s] trait OperationObserver[F[_], A] { self =>
  def start(time: OperationStart): F[ObservedOperation[F, A]]

  /** Start the other observer within this observer's scope. Complete in reverse order so a trace observer can enclose
    * metric recording (including exemplar capture) before ending its span. Attempt both completions even when one
    * fails.
    */
  final def followedBy(other: OperationObserver[F, A])(implicit F: Concurrent[F]): OperationObserver[F, A] =
    new OperationObserver[F, A] {
      def start(time: OperationStart): F[ObservedOperation[F, A]] =
        self.start(time).flatMap { outer =>
          outer.run(other.start(time)).map { inner =>
            ObservedOperation(
              outer.run.compose(inner.run),
              completion => (F.unit >> inner.complete(completion)).guarantee(F.unit >> outer.complete(completion))
            )
          }
        }
    }
}

private[otel4s] object OperationObserver {
  def scopeOnly[F[_]: Applicative, A](scope: F ~> F): OperationObserver[F, A] =
    new OperationObserver[F, A] {
      def start(time: OperationStart): F[ObservedOperation[F, A]] =
        Applicative[F].pure(ObservedOperation(scope, _ => Applicative[F].unit))
    }
}
