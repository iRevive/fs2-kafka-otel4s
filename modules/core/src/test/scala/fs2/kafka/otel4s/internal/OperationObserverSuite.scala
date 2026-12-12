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

import cats.Applicative
import cats.arrow.FunctionK
import cats.effect.{Clock, Deferred, IO, Ref, Resource}
import cats.syntax.all._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class OperationObserverSuite extends CatsEffectSuite {
  private def clock(state: Ref[IO, (FiniteDuration, FiniteDuration)]): Clock[IO] = new Clock[IO] {
    def applicative: Applicative[IO] = Applicative[IO]
    def realTime: IO[FiniteDuration] = state.get.map(_._1)
    def monotonic: IO[FiniteDuration] = state.get.map(_._2)
  }

  private def observer(complete: OperationCompletion[Int] => IO[Unit]): OperationObserver[IO, Int] =
    new OperationObserver[IO, Int] {
      def start(time: OperationStart): Resource[IO, ObservedOperation[IO, Int]] =
        Resource.pure(ObservedOperation(FunctionK.id[IO], complete))
    }

  test("observers share the same frozen interval, independently of wall-clock changes and recording overhead") {
    for {
      state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
      c = clock(state)
      completed <- Ref.of[IO, Vector[OperationCompletion[Int]]](Vector.empty)
      outer = observer(value => completed.update(_ :+ value))
      inner = observer(value => completed.update(_ :+ value) *> state.set((1.second, 50.seconds)))
      result <- OperationLifecycle.run(OperationObserver.resource(outer.followedBy(inner))(implicitly, c))(
        state.set((500.seconds, 12.seconds)).as(42)
      )
      values <- completed.get
    } yield {
      val expected = OperationCompletion(OperationTime(100.seconds, 2.seconds), Resource.ExitCase.Succeeded, Some(42))
      assertEquals(result, 42)
      assertEquals(values, Vector(expected, expected))
      assertEquals(expected.time.end, 102.seconds)
    }
  }

  for (outcome <- List("failure", "cancellation")) {
    test(s"$outcome has one shared end and no successful result") {
      val failure = new RuntimeException("failed")
      for {
        state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
        c = clock(state)
        completed <- Ref.of[IO, Vector[OperationCompletion[Int]]](Vector.empty)
        started <- Deferred[IO, Unit]
        work = state.set((1.second, 13.seconds)) *> started.complete(()) *> (
          if (outcome == "failure") IO.raiseError[Int](failure) else IO.never[Int]
        )
        fiber <- OperationLifecycle
          .run(OperationObserver.resource(observer(value => completed.update(_ :+ value)))(implicitly, c))(work)
          .attempt
          .start
        _ <- started.get
        _ <- if (outcome == "cancellation") fiber.cancel else IO.unit
        _ <- fiber.join
        values <- completed.get
      } yield {
        val exit = if (outcome == "failure") Resource.ExitCase.Errored(failure) else Resource.ExitCase.Canceled
        assertEquals(values, Vector(OperationCompletion[Int](OperationTime(100.seconds, 3.seconds), exit, None)))
      }
    }
  }

  test("deferred observations include delay before awaiting and complete once without memoizing effects") {
    for {
      state <- Ref.of[IO, (FiniteDuration, FiniteDuration)]((100.seconds, 10.seconds))
      c = clock(state)
      completed <- Ref.of[IO, Vector[OperationCompletion[Int]]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      await <- OperationLifecycle.deferred(
        OperationObserver.resource(observer(value => completed.update(_ :+ value)))(implicitly, c)
      )(
        state.set((500.seconds, 11.seconds)).as(calls.updateAndGet(_ + 1))
      )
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
        Vector(OperationCompletion(OperationTime(100.seconds, 10.seconds), Resource.ExitCase.Succeeded, Some(1)))
      )
    }
  }

  test("observer acquisition unwinds preceding resources without fabricating a completed operation") {
    val failure = new RuntimeException("observer acquisition")
    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      first = new OperationObserver[IO, Int] {
        def start(time: OperationStart): Resource[IO, ObservedOperation[IO, Int]] =
          Resource
            .make(events.update(_ :+ "acquire"))(_ => events.update(_ :+ "release"))
            .as(ObservedOperation(FunctionK.id[IO], _ => events.update(_ :+ "complete")))
      }
      second = new OperationObserver[IO, Int] {
        def start(time: OperationStart): Resource[IO, ObservedOperation[IO, Int]] =
          Resource.eval(IO.raiseError(failure))
      }
      result <- OperationLifecycle
        .run(OperationObserver.resource(first.followedBy(second)))(events.update(_ :+ "business").as(42))
        .attempt
      log <- events.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(log, Vector("acquire", "release"))
    }
  }

  test("failing completion still attempts the enclosing observer") {
    val failure = new RuntimeException("metric recording")
    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      first = observer(_ => events.update(_ :+ "outer"))
      second = observer(_ => events.update(_ :+ "inner") *> IO.raiseError(failure))
      result <- OperationLifecycle.run(OperationObserver.resource(first.followedBy(second)))(IO.pure(42)).attempt
      log <- events.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(log, Vector("inner", "outer"))
    }
  }
  test("a synchronous completion callback failure still completes the other observer") {
    val failure = new IllegalStateException("callback construction")
    for {
      completed <- Ref.of[IO, Boolean](false)
      outer = observer(_ => completed.set(true))
      inner = observer(_ => throw failure)
      result <- OperationLifecycle.run(OperationObserver.resource(outer.followedBy(inner)))(IO.pure(42)).attempt
      recorded <- completed.get
    } yield {
      assertEquals(result, Left(failure))
      assert(recorded)
    }
  }

}
