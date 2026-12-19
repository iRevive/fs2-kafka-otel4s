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

import cats.effect.{Deferred, IO, Ref, Temporal}
import cats.effect.kernel.{Fiber, Poll, Unique}

import scala.concurrent.duration.FiniteDuration

/** IO concurrency and timers with clock readings controlled by each test. */
object TestTemporal {
  def apply(realTime: IO[FiniteDuration], monotonic: IO[FiniteDuration]): Temporal[IO] =
    new Controlled(realTime, monotonic)

  private final class Controlled(
      val realTime: IO[FiniteDuration],
      val monotonic: IO[FiniteDuration]
  ) extends Temporal[IO] {
    private val delegate = Temporal[IO]

    def pure[A](value: A): IO[A] = IO.pure(value)
    def flatMap[A, B](fa: IO[A])(f: A => IO[B]): IO[B] = fa.flatMap(f)
    def tailRecM[A, B](value: A)(f: A => IO[Either[A, B]]): IO[B] = delegate.tailRecM(value)(f)
    def raiseError[A](error: Throwable): IO[A] = IO.raiseError(error)
    def handleErrorWith[A](fa: IO[A])(f: Throwable => IO[A]): IO[A] = fa.handleErrorWith(f)
    def forceR[A, B](fa: IO[A])(fb: IO[B]): IO[B] = delegate.forceR(fa)(fb)
    def uncancelable[A](body: Poll[IO] => IO[A]): IO[A] = IO.uncancelable(body)
    def canceled: IO[Unit] = IO.canceled
    def onCancel[A](fa: IO[A], fin: IO[Unit]): IO[A] = fa.onCancel(fin)
    def start[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] = fa.start
    def never[A]: IO[A] = IO.never
    def cede: IO[Unit] = IO.cede
    def ref[A](value: A): IO[Ref[IO, A]] = Ref.of[IO, A](value)
    def deferred[A]: IO[Deferred[IO, A]] = Deferred[IO, A]
    def unique: IO[Unique.Token] = delegate.unique
    protected def sleep(duration: FiniteDuration): IO[Unit] = IO.sleep(duration)
  }
}
