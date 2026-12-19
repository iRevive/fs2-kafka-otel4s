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
import cats.effect.{Deferred, IO, Outcome, Ref, Resource}
import cats.syntax.all._
import munit.CatsEffectSuite

final class OperationLifecycleSuite extends CatsEffectSuite {

  private val failure = new RuntimeException("business failure")

  private def observation(log: Ref[IO, Vector[String]]): IO[ObservedOperation[IO, Int]] =
    log
      .update(_ :+ "start")
      .as(
        ObservedOperation[IO, Int](
          cats.arrow.FunctionK.id[IO],
          completion =>
            completion.result.traverse_(value => log.update(_ :+ s"success:$value")) *>
              log.update(_ :+ (completion.outcome match {
                case Resource.ExitCase.Succeeded  => "complete:success"
                case Resource.ExitCase.Errored(e) => s"complete:${e.getMessage}"
                case Resource.ExitCase.Canceled   => "complete:canceled"
              }))
        )
      )

  private def observer(started: IO[ObservedOperation[IO, Int]]): OperationObserver[IO, Int] =
    new OperationObserver[IO, Int] {
      def start(time: OperationStart): IO[ObservedOperation[IO, Int]] = started
    }

  test("regular operation preserves success and completes after annotation") {
    preservesSuccess(deferred = false)
  }

  test("deferred operation preserves success and completes after annotation") {
    preservesSuccess(deferred = true)
  }

  test("regular operation preserves failure without successful annotation") {
    preservesFailure(deferred = false)
  }

  test("deferred operation preserves failure without successful annotation") {
    preservesFailure(deferred = true)
  }

  test("regular operation completes on cancellation") {
    completesOnCancellation(deferred = false)
  }

  test("deferred operation completes on cancellation") {
    completesOnCancellation(deferred = true)
  }

  private def run(deferred: Boolean)(started: IO[ObservedOperation[IO, Int]])(work: IO[Int]): IO[Int] =
    if (deferred) OperationLifecycle.deferred(observer(started))(IO.pure(work)).flatten
    else OperationLifecycle.run(observer(started))(work)

  private def preservesSuccess(deferred: Boolean): IO[Unit] = {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      result <- run(deferred)(observation(log))(log.update(_ :+ "business").as(42))
      entries <- log.get
    } yield {
      assertEquals(result, 42)
      assertEquals(entries, Vector("start", "business", "success:42", "complete:success"))
    }
  }

  private def preservesFailure(deferred: Boolean): IO[Unit] = {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      result <- run(deferred)(observation(log))(IO.raiseError[Int](failure)).attempt
      entries <- log.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(entries, Vector("start", "complete:business failure"))
    }
  }

  private def completesOnCancellation(deferred: Boolean): IO[Unit] = {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      started <- Deferred[IO, Unit]
      fiber <- run(deferred)(observation(log))(started.complete(()) *> IO.never[Int]).start
      _ <- started.get
      _ <- fiber.cancel
      result <- fiber.join
      entries <- log.get
    } yield {
      assert(result.isInstanceOf[Outcome.Canceled[IO, Throwable, Int]])
      assertEquals(entries, Vector("start", "complete:canceled"))
    }
  }

  test("outer submission failure completes without transferring ownership") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      result <- OperationLifecycle.deferred(observer(observation(log)))(IO.raiseError[IO[Int]](failure)).attempt
      entries <- log.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(entries, Vector("start", "complete:business failure"))
    }
  }

  test("outer submission cancellation completes without transferring ownership") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      started <- Deferred[IO, Unit]
      fiber <- OperationLifecycle.deferred(observer(observation(log)))(started.complete(()) *> IO.never[IO[Int]]).start
      _ <- started.get
      _ <- fiber.cancel
      entries <- log.get
    } yield assertEquals(entries, Vector("start", "complete:canceled"))
  }

  test("successful submission and an abandoned acknowledgment retain ownership without running it") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      _ <- OperationLifecycle.deferred(observer(observation(log)))(IO.pure(log.update(_ :+ "await").as(42)))
      entries <- log.get
    } yield assertEquals(entries, Vector("start"))
  }

  test("repeated awaits preserve effects and results while completing only once") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      await <- OperationLifecycle.deferred(observer(observation(log)))(IO.pure(calls.updateAndGet(_ + 1)))
      first <- await
      second <- await
      entries <- log.get
    } yield {
      assertEquals((first, second), (1, 2))
      assertEquals(entries, Vector("start", "success:1", "complete:success"))
    }
  }

  test("evaluating the outer effect twice allocates independent operations") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      operation = OperationLifecycle.deferred(observer(observation(log)))(IO.pure(IO.pure(42)))
      _ <- operation.flatten
      _ <- operation.flatten
      entries <- log.get
    } yield assertEquals(entries, Vector.fill(2)(Vector("start", "success:42", "complete:success")).flatten)
  }

  test("concurrent awaits: first success owns finalization and other evaluations preserve their results") {
    concurrentAwaits(IO.pure(2), Some(Right(2)), Vector("start", "success:2", "complete:success"))
  }

  test("concurrent awaits: first failure owns finalization and other evaluations preserve their results") {
    concurrentAwaits(IO.raiseError(failure), Some(Left(failure)), Vector("start", "complete:business failure"))
  }

  test("concurrent awaits: first cancellation owns finalization and other evaluations preserve their results") {
    concurrentAwaits(IO.canceled *> IO.never[Int], None, Vector("start", "complete:canceled"))
  }

  private def concurrentAwaits(
      fastWork: IO[Int],
      expectedResult: Option[Either[Throwable, Int]],
      expectedEntries: Vector[String]
  ): IO[Unit] = {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      work = calls.getAndUpdate(_ + 1).flatMap {
        case 0 => started.complete(()) *> gate.get.as(1)
        case _ => fastWork
      }
      await <- OperationLifecycle.deferred(observer(observation(log)))(IO.pure(work))
      slow <- await.start
      _ <- started.get
      fast <- await.attempt.start
      fastOutcome <- fast.join
      fastResult <- fastOutcome match {
        case Outcome.Succeeded(result) => result.map(Some(_))
        case Outcome.Canceled()        => IO.pure(None)
        case Outcome.Errored(e)        => IO.raiseError[Option[Either[Throwable, Int]]](e)
      }
      _ <- gate.complete(())
      slowResult <- slow.joinWithNever
      count <- calls.get
      entries <- log.get
    } yield {
      assertEquals(slowResult, 1)
      assertEquals(count, 2)
      assertEquals(fastResult, expectedResult)
      assertEquals(entries, expectedEntries)
    }
  }

  test("a losing await completes while the winner is finalizing, without retrying its annotation") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      annotating <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      started = observation(log).map { owned =>
        owned.copy(complete =
          (completion: OperationCompletion[Int]) => annotating.complete(()) *> gate.get *> owned.complete(completion)
        )
      }
      await <- OperationLifecycle.deferred(observer(started))(IO.pure(IO.pure(42)))
      winner <- await.start
      _ <- annotating.get
      loser <- await
      before <- log.get
      _ <- gate.complete(())
      result <- winner.joinWithNever
      after <- log.get
    } yield {
      assertEquals((loser, result), (42, 42))
      assertEquals(before, Vector("start"))
      assertEquals(after, Vector("start", "success:42", "complete:success"))
    }
  }

  test("later awaits preserve their results without retrying failed completion") {
    val annotationFailure = new RuntimeException("annotation failure")
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      started = observation(log).map(
        _.copy(complete =
          (_: OperationCompletion[Int]) => log.update(_ :+ "annotation") *> IO.raiseError[Unit](annotationFailure)
        )
      )
      await <- OperationLifecycle.deferred(observer(started))(IO.pure(calls.updateAndGet(_ + 1)))
      first <- await.attempt
      second <- await
      entries <- log.get
    } yield {
      assertEquals(first, Left(annotationFailure))
      assertEquals(second, 2)
      assertEquals(entries, Vector("start", "annotation"))
    }
  }

  test("business effect and completion execute in the operation scope") {
    for {
      active <- cats.effect.IOLocal(false)
      observed <- Ref.of[IO, Vector[Boolean]](Vector.empty)
      observe = active.get.flatMap(value => observed.update(_ :+ value))
      scoped = new (IO ~> IO) {
        def apply[A](fa: IO[A]): IO[A] =
          active.get.flatMap(previous => active.set(true) *> fa.guarantee(active.set(previous)))
      }
      started = IO.pure(ObservedOperation[IO, Int](scoped, _ => observe))
      await <- OperationLifecycle.deferred(observer(started))(observe.as(observe.as(42)))
      before <- active.get
      _ <- await
      after <- active.get
      values <- observed.get
    } yield {
      assertEquals(values, Vector(true, true, true))
      assertEquals((before, after), (false, false))
    }
  }
}
