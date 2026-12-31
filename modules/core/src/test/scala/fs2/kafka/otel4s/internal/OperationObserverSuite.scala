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

import cats.arrow.FunctionK
import cats.effect.{Deferred, IO, Ref, Resource, Temporal}
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class OperationObserverSuite extends CatsEffectSuite {
  private def temporal(state: Ref[IO, (FiniteDuration, FiniteDuration)]): Temporal[IO] =
    TestTemporal(state.get.map(_._1), state.get.map(_._2))

  private def observer(complete: OperationCompletion[Int] => IO[Unit]): OperationObserver[IO, Int] =
    new OperationObserver[IO, Int] {
      def start(time: OperationStart): IO[ObservedOperation[IO, Int]] =
        IO.pure(ObservedOperation(FunctionK.id[IO], complete))
    }

  test("observers share frozen wall-clock boundaries and monotonic duration, excluding recording overhead") {
    for {
      state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
      c = temporal(state)
      completed <- Ref.of[IO, Vector[OperationCompletion[Int]]](Vector.empty)
      outer = observer(value => completed.update(_ :+ value))
      inner = observer(value => completed.update(_ :+ value) *> state.set((1.second, 50.seconds)))
      result <- OperationLifecycle.run(outer.followedBy(inner))(
        state.set((500.seconds, 12.seconds)).as(42)
      )(using c)
      values <- completed.get
    } yield {
      val expected =
        OperationCompletion(OperationTime(100.seconds, 500.seconds, 2.seconds), Resource.ExitCase.Succeeded, Some(42))
      assertEquals(result, 42)
      assertEquals(values, Vector(expected, expected))
    }
  }

  test("failure has one shared end and no successful result") {
    val failure = new RuntimeException("failed")
    unsuccessfulCompletion(IO.raiseError(failure), Resource.ExitCase.Errored(failure), cancel = false)
  }

  test("cancellation has one shared end and no successful result") {
    unsuccessfulCompletion(IO.never[Int], Resource.ExitCase.Canceled, cancel = true)
  }

  private def unsuccessfulCompletion(workEffect: IO[Int], exit: Resource.ExitCase, cancel: Boolean): IO[Unit] = {
    for {
      state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
      c = temporal(state)
      completed <- Ref.of[IO, Vector[OperationCompletion[Int]]](Vector.empty)
      started <- Deferred[IO, Unit]
      work = state.set((1.second, 13.seconds)) *> started.complete(()) *> workEffect
      fiber <- OperationLifecycle
        .run(observer(value => completed.update(_ :+ value)))(work)(using c)
        .attempt
        .start
      _ <- started.get
      _ <- if (cancel) fiber.cancel else IO.unit
      _ <- fiber.join
      values <- completed.get
    } yield {
      assertEquals(
        values,
        Vector(OperationCompletion[Int](OperationTime(100.seconds, 1.second, 3.seconds), exit, None))
      )
    }
  }

  test("deferred observations include delay before awaiting and complete once without memoizing effects") {
    for {
      state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
      c = temporal(state)
      completed <- Ref.of[IO, Vector[OperationCompletion[Int]]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      await <- OperationLifecycle.deferred(observer(value => completed.update(_ :+ value)))(
        state.set((500.seconds, 11.seconds)).as(calls.updateAndGet(_ + 1))
      )(using c)
      before <- completed.get
      _ <- state.set((1.second, 20.seconds))
      first <- await
      _ <- state.set((1.second, 30.seconds))
      second <- await
      values <- completed.get
    } yield {
      assertEquals(before, Vector.empty)
      assertEquals((first, second), (1, 2))
      assertEquals(
        values,
        Vector(
          OperationCompletion(OperationTime(100.seconds, 1.second, 10.seconds), Resource.ExitCase.Succeeded, Some(1))
        )
      )
    }
  }

  test("regular operation: synchronous inner completion failure preserves the other observer") {
    synchronousCompletionFailure(innerThrows = true, deferred = false)
  }

  test("regular operation: synchronous outer completion failure preserves the other observer") {
    synchronousCompletionFailure(innerThrows = false, deferred = false)
  }

  test("deferred operation: synchronous inner completion failure preserves the other observer") {
    synchronousCompletionFailure(innerThrows = true, deferred = true)
  }

  test("deferred operation: synchronous outer completion failure preserves the other observer") {
    synchronousCompletionFailure(innerThrows = false, deferred = true)
  }

  private def synchronousCompletionFailure(innerThrows: Boolean, deferred: Boolean): IO[Unit] = {
    val failure = new IllegalStateException("completion construction")
    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      outer = observer(_ => if (!innerThrows) throw failure else events.update(_ :+ "outer"))
      inner = observer(_ => if (innerThrows) throw failure else events.update(_ :+ "inner"))
      combined = outer.followedBy(inner)
      result <- (if (deferred) OperationLifecycle.deferred(combined)(IO.pure(IO.pure(42))).flatten
                 else OperationLifecycle.run(combined)(IO.pure(42))).attempt
      log <- events.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(log, Vector(if (innerThrows) "outer" else "inner"))
    }
  }

  test("failing completion still attempts the enclosing observer") {
    val failure = new RuntimeException("metric recording")
    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      first = observer(_ => events.update(_ :+ "outer"))
      second = observer(_ => events.update(_ :+ "inner") *> IO.raiseError(failure))
      result <- OperationLifecycle.run(first.followedBy(second))(IO.pure(42)).attempt
      log <- events.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(log, Vector("inner", "outer"))
    }
  }

}
