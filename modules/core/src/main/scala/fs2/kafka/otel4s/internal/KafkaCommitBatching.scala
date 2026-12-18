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

import cats.Parallel
import cats.effect.Temporal
import cats.effect.kernel.instances.spawn
import cats.syntax.all._
import fs2.Pipe
import fs2.kafka.{CommittableOffset, CommittableOffsetBatch}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

import scala.concurrent.duration.FiniteDuration

/** Batches offsets while retaining each original committer. Only commit calls are observed; batch waiting has no
  * operation lifecycle. Committers in a batch run concurrently, and a failed or canceled commit stops the pipe.
  */
private[otel4s] object KafkaCommitBatching {
  def within[F[_]: Temporal](n: Int, d: FiniteDuration)(
      observe: (Map[TopicPartition, OffsetAndMetadata], F[Unit]) => F[Unit]
  ): Pipe[F, CommittableOffset[F], Unit] = {
    implicit val parallel: Parallel[F] = spawn.parallelForGenSpawn[F, Throwable]

    _.groupWithin(n, d).evalMap { chunk =>
      val batch = CommittableOffsetBatch.fromFoldable(chunk)
      batch.offsets.toList.parTraverse_ { case (committer, offsets) =>
        observe(offsets, committer.commit(offsets))
      }
    }
  }
}
