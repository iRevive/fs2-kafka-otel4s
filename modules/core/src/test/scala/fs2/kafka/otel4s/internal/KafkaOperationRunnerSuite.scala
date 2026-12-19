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
import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

import java.util.concurrent.atomic.AtomicInteger

final class KafkaOperationRunnerSuite extends CatsEffectSuite {
  test("metadata is shared across observer callbacks and refreshed for each effect evaluation") {
    val allocations = new AtomicInteger(0)
    def metadata: KafkaOperationMetadata = {
      allocations.incrementAndGet()
      KafkaOperationMetadata(Set(KafkaDestination("orders", None)))
    }
    val observation = new KafkaObservation[IO] {
      def durationEnabled(operation: KafkaOperation): Boolean = true
      def deliveryEnabled: Boolean = false
      def observer[A](
          operation: KafkaOperation,
          metadata: => KafkaOperationMetadata,
          resultMetadata: A => KafkaOperationMetadata
      ): OperationObserver[IO, A] =
        new OperationObserver[IO, A] {
          def start(time: OperationStart): IO[ObservedOperation[IO, A]] =
            IO(metadata).as(
              ObservedOperation[IO, A](
                FunctionK.id[IO],
                completion => completion.result.traverse_(value => IO(resultMetadata(value)).void) *> IO(metadata).void
              )
            )
        }
      def delivered(counts: => Map[KafkaDestination, Long], group: Option[String]): IO[Unit] = IO.unit
      def submitted(counts: => Map[KafkaDestination, Long]): IO[Unit] = IO.unit
    }
    val runner = new KafkaOperationRunner[IO](observation)
    val run = runner.run[Int](KafkaOperation.Process, metadata, IO.pure(None))(IO.pure(42))
    for {
      first <- run
      second <- run
    } yield {
      assertEquals((first, second), (42, 42))
      assertEquals(allocations.get(), 2)
    }
  }

  test("disabled observations do not evaluate metadata") {
    val runner = new KafkaOperationRunner[IO](KafkaObservation.noop[IO])
    runner
      .run[Int](KafkaOperation.Process, throw new AssertionError("disabled metadata"), IO.pure(None))(IO.pure(42))
      .map(value => assertEquals(value, 42))
  }
}
