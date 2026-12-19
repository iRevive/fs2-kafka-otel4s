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

package fs2.kafka.otel4s.trace

import cats.effect.Temporal
import fs2.kafka._
import fs2.kafka.otel4s.internal._
import fs2.kafka.otel4s.trace.internal.{KafkaPreparedSend, ProducerTracing}
import cats.syntax.all._

/** Configured producer tracing operations independent of a live Kafka producer.
  *
  * Uses the same span policy, batch mode, header preservation, and result attributes as [[TracedKafkaProducer]].
  * Suppressing send spans retains header propagation and configured per-record create spans. A noop handle calls the
  * callback directly without propagation or metadata lookup.
  */
sealed trait ProducerSpans[F[_]] {

  /** Prepares records and submits them through `send`, which must publish the supplied prepared records.
    *
    * The outer effect submits records; the returned acknowledgment effect completes and finalizes the send span.
    * Evaluate both stages, normally with `.flatten`. Abandoning the acknowledgment effect leaves the send span open.
    * Delaying acknowledgment evaluation includes that delay in the send duration. Repeated or concurrent evaluation
    * still runs the original acknowledgment effect each time; only its first terminal outcome annotates and finalizes
    * the send span. Canceling an acknowledgment does not establish whether Kafka accepted the records. Empty input
    * still calls `send`, without creating spans or resolving metadata. Each invocation resolves metadata through the
    * supplied provider. Generated create spans cover each record's preparation and header injection, ending before
    * submission; their contexts remain available for propagation and send links. Transaction orchestration belongs to
    * the caller or [[TracedKafkaProducer]].
    *
    * For nonempty input, acknowledgment and its finalizers run with the context captured before sending: the send span,
    * if enabled, baggage, and custom values. This also works when send spans are disabled or acknowledgment runs in
    * another fiber. The caller's context is restored after success, failure, or cancellation. Empty inputs and noop
    * handles skip context capture.
    */
  def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
      send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
  ): F[F[ProducerResult[K, V]]]

}

private[otel4s] object ProducerSpans {
  def apply[F[_]: Temporal](
      tracing: ProducerTracing[F]
  ): Impl[F] = new Impl(tracing)

  def noop[F[_]]: ProducerSpans[F] = new Noop[F]

  private final class Noop[F[_]] extends ProducerSpans[F] {
    override def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] = send(records)
  }

  private[otel4s] final class Impl[F[_]: Temporal](
      tracing: ProducerTracing[F]
  ) extends ProducerSpans[F] {
    private[trace] def injectHeaders[K, V](record: ProducerRecord[K, V]): F[ProducerRecord[K, V]] =
      tracing.injectHeaders(record)
    private[trace] def injectHeaders[K, V](records: ProducerRecords[K, V]): F[ProducerRecords[K, V]] =
      tracing.injectHeaders(records)

    override def produce[K: KafkaMessageKey, V](records: ProducerRecords[K, V])(
        send: ProducerRecords[K, V] => F[F[ProducerResult[K, V]]]
    ): F[F[ProducerResult[K, V]]] =
      if (records.isEmpty) send(records)
      else
        tracing.prepare(records).flatMap {
          case KafkaPreparedSend.Scoped(prepared, scope) =>
            scope(prepared.flatMap(send).map(await => scope(await)))
          case KafkaPreparedSend.Observed(prepared, observer) =>
            OperationLifecycle.deferred(observer)(prepared.flatMap(send))
        }
  }
}
