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

  private def scope(log: Ref[IO, Vector[String]]): Resource[IO, ObservedOperation[IO, Int]] =
    Resource
      .makeCase(log.update(_ :+ "acquire")) { (_, outcome) =>
        log.update(_ :+ (outcome match {
          case Resource.ExitCase.Succeeded  => "release:success"
          case Resource.ExitCase.Errored(e) => s"release:${e.getMessage}"
          case Resource.ExitCase.Canceled   => "release:canceled"
        }))
      }
      .as(
        ObservedOperation[IO, Int](
          cats.arrow.FunctionK.id[IO],
          completion => completion.result.traverse_(value => log.update(_ :+ s"success:$value"))
        )
      )

  private def observer(resource: Resource[IO, ObservedOperation[IO, Int]]): OperationObserver[IO, Int] =
    new OperationObserver[IO, Int] {
      def start(time: OperationStart): Resource[IO, ObservedOperation[IO, Int]] = resource
    }

  for (deferred <- List(false, true)) {
    def run(resource: Resource[IO, ObservedOperation[IO, Int]])(work: IO[Int]): IO[Int] =
      if (deferred) OperationLifecycle.deferred(observer(resource))(IO.pure(work)).flatten
      else OperationLifecycle.run(observer(resource))(work)

    test(s"regular/deferred=$deferred preserves success and releases after annotation") {
      for {
        log <- Ref.of[IO, Vector[String]](Vector.empty)
        result <- run(scope(log))(log.update(_ :+ "business").as(42))
        entries <- log.get
      } yield {
        assertEquals(result, 42)
        assertEquals(entries, Vector("acquire", "business", "success:42", "release:success"))
      }
    }

    test(s"regular/deferred=$deferred preserves failure without successful annotation") {
      for {
        log <- Ref.of[IO, Vector[String]](Vector.empty)
        result <- run(scope(log))(IO.raiseError[Int](failure)).attempt
        entries <- log.get
      } yield {
        assertEquals(result, Left(failure))
        assertEquals(entries, Vector("acquire", "release:business failure"))
      }
    }

    test(s"regular/deferred=$deferred cancellation releases ownership") {
      for {
        log <- Ref.of[IO, Vector[String]](Vector.empty)
        started <- Deferred[IO, Unit]
        fiber <- run(scope(log))(started.complete(()) *> IO.never[Int]).start
        _ <- started.get
        _ <- fiber.cancel
        result <- fiber.join
        entries <- log.get
      } yield {
        assert(result.isInstanceOf[Outcome.Canceled[IO, Throwable, Int]])
        assertEquals(entries, Vector("acquire", "release:canceled"))
      }
    }

    test(s"regular/deferred=$deferred still releases when annotation fails") {
      val annotationFailure = new RuntimeException("annotation failure")
      for {
        log <- Ref.of[IO, Vector[String]](Vector.empty)
        resource = scope(log).map(
          _.copy(complete = (_: OperationCompletion[Int]) => IO.raiseError[Unit](annotationFailure))
        )
        result <- run(resource)(IO.pure(42)).attempt
        entries <- log.get
      } yield {
        assertEquals(result, Left(annotationFailure))
        assertEquals(entries, Vector("acquire", "release:success"))
      }
    }

    test(s"regular/deferred=$deferred acquisition failure unwinds preceding resources") {
      for {
        log <- Ref.of[IO, Vector[String]](Vector.empty)
        resource = scope(log).flatMap(_ => Resource.eval(IO.raiseError[ObservedOperation[IO, Int]](failure)))
        result <- run(resource)(log.update(_ :+ "business").as(42)).attempt
        entries <- log.get
      } yield {
        assertEquals(result, Left(failure))
        assertEquals(entries, Vector("acquire", "release:business failure"))
      }
    }
  }

  test("outer submission failure releases without transferring ownership") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      result <- OperationLifecycle.deferred(observer(scope(log)))(IO.raiseError[IO[Int]](failure)).attempt
      entries <- log.get
    } yield {
      assertEquals(result, Left(failure))
      assertEquals(entries, Vector("acquire", "release:business failure"))
    }
  }

  test("outer submission cancellation releases without transferring ownership") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      started <- Deferred[IO, Unit]
      fiber <- OperationLifecycle.deferred(observer(scope(log)))(started.complete(()) *> IO.never[IO[Int]]).start
      _ <- started.get
      _ <- fiber.cancel
      entries <- log.get
    } yield assertEquals(entries, Vector("acquire", "release:canceled"))
  }

  test("successful submission and an abandoned acknowledgment retain ownership without running it") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      _ <- OperationLifecycle.deferred(observer(scope(log)))(IO.pure(log.update(_ :+ "await").as(42)))
      entries <- log.get
    } yield assertEquals(entries, Vector("acquire"))
  }

  test("repeated awaits preserve effects and results while annotating and releasing only once") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      await <- OperationLifecycle.deferred(observer(scope(log)))(IO.pure(calls.updateAndGet(_ + 1)))
      first <- await
      second <- await
      entries <- log.get
    } yield {
      assertEquals((first, second), (1, 2))
      assertEquals(entries, Vector("acquire", "success:1", "release:success"))
    }
  }

  test("evaluating the outer effect twice allocates independent operations") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      operation = OperationLifecycle.deferred(observer(scope(log)))(IO.pure(IO.pure(42)))
      _ <- operation.flatten
      _ <- operation.flatten
      entries <- log.get
    } yield assertEquals(entries, Vector.fill(2)(Vector("acquire", "success:42", "release:success")).flatten)
  }

  for (winner <- List("success", "failure", "cancellation")) {
    test(s"concurrent awaits: first $winner owns finalization and other evaluations preserve their results") {
      for {
        log <- Ref.of[IO, Vector[String]](Vector.empty)
        calls <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        gate <- Deferred[IO, Unit]
        work = calls.getAndUpdate(_ + 1).flatMap {
          case 0 => started.complete(()) *> gate.get.as(1)
          case _ =>
            winner match {
              case "failure"      => IO.raiseError[Int](failure)
              case "cancellation" => IO.canceled *> IO.never[Int]
              case _              => IO.pure(2)
            }
        }
        await <- OperationLifecycle.deferred(observer(scope(log)))(IO.pure(work))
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
        winner match {
          case "failure" =>
            assertEquals(fastResult, Some(Left(failure)))
            assertEquals(entries, Vector("acquire", "release:business failure"))
          case "cancellation" =>
            assertEquals(fastResult, None)
            assertEquals(entries, Vector("acquire", "release:canceled"))
          case _ => assertEquals(entries, Vector("acquire", "success:2", "release:success"))
        }
      }
    }
  }

  test("a losing await completes while the winner is finalizing, without retrying its annotation") {
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      annotating <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      resource = scope(log).map { owned =>
        owned.copy(complete =
          (completion: OperationCompletion[Int]) => annotating.complete(()) *> gate.get *> owned.complete(completion)
        )
      }
      await <- OperationLifecycle.deferred(observer(resource))(IO.pure(IO.pure(42)))
      winner <- await.start
      _ <- annotating.get
      loser <- await
      before <- log.get
      _ <- gate.complete(())
      result <- winner.joinWithNever
      after <- log.get
    } yield {
      assertEquals((loser, result), (42, 42))
      assertEquals(before, Vector("acquire"))
      assertEquals(after, Vector("acquire", "success:42", "release:success"))
    }
  }

  test("annotation failure releases once and later awaits do not retry failed telemetry") {
    val annotationFailure = new RuntimeException("annotation failure")
    for {
      log <- Ref.of[IO, Vector[String]](Vector.empty)
      calls <- Ref.of[IO, Int](0)
      resource = scope(log).map(
        _.copy(complete =
          (_: OperationCompletion[Int]) => log.update(_ :+ "annotation") *> IO.raiseError[Unit](annotationFailure)
        )
      )
      await <- OperationLifecycle.deferred(observer(resource))(IO.pure(calls.updateAndGet(_ + 1)))
      first <- await.attempt
      second <- await
      entries <- log.get
    } yield {
      assertEquals(first, Left(annotationFailure))
      assertEquals(second, 2)
      assertEquals(entries, Vector("acquire", "annotation", "release:success"))
    }
  }

  test("business effect, annotation and release all execute in the operation scope") {
    for {
      active <- cats.effect.IOLocal(false)
      observed <- Ref.of[IO, Vector[Boolean]](Vector.empty)
      observe = active.get.flatMap(value => observed.update(_ :+ value))
      scoped = new (IO ~> IO) {
        def apply[A](fa: IO[A]): IO[A] =
          active.get.flatMap(previous => active.set(true) *> fa.guarantee(active.set(previous)))
      }
      resource = Resource.make(IO.unit)(_ => observe).as(ObservedOperation[IO, Int](scoped, _ => observe))
      await <- OperationLifecycle.deferred(observer(resource))(observe.as(observe.as(42)))
      before <- active.get
      _ <- await
      after <- active.get
      values <- observed.get
    } yield {
      assertEquals(values, Vector(true, true, true, true))
      assertEquals((before, after), (false, false))
    }
  }
}
