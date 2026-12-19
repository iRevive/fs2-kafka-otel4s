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

package fs2.kafka.otel4s.trace.internal

import cats.effect.Temporal
import cats.syntax.functor._
import fs2.kafka.otel4s.BuildInfo
import fs2.kafka.otel4s.trace._
import org.typelevel.otel4s.context.ContextManager
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}

/** Shared tracing configuration and backend. Preparation never executes the caller's business effect. */
private[otel4s] final class KafkaTracing[F[_]: Temporal: Tracer: ContextManager](config: KafkaTracer.Config) {
  val consumer: ConsumerTracing[F] = new ConsumerTracing(config)
  def producer(metadata: ProducerMetadata.Provider[F]): ProducerTracing[F] = new ProducerTracing(metadata, config)
}

private[otel4s] object KafkaTracing {
  def create[F[_]: Temporal: TracerProvider: ContextManager](config: KafkaTracer.Config): F[KafkaTracing[F]] =
    TracerProvider[F].tracer(config.tracerName).withVersion(BuildInfo.version).get.map { implicit tracer =>
      new KafkaTracing(config)
    }
}
