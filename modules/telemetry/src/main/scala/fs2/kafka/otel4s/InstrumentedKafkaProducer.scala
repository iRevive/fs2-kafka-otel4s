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

package fs2.kafka.otel4s

import cats.effect.Temporal
import fs2.kafka._
import fs2.kafka.otel4s.internal.{KafkaProducerClient, KafkaProducerDelegate}
import fs2.kafka.otel4s.trace._
import fs2.kafka.otel4s.trace.internal.KafkaTracing

/** A producer implementing the upstream interface with tracing and metrics sharing one operation owner. Send
  * spans/histograms finish at the first terminal await; abandoned awaits remain unfinished. Enabled sent counts record
  * successful outer submissions immediately; failed/canceled submissions omit unknown partial sends.
  */
sealed trait InstrumentedKafkaProducer[F[_], K, V] extends TracedKafkaProducer[F, K, V] {

  /** The raw client. Operations invoked directly on it bypass this handle's instrumentation. */
  def underlying: KafkaProducer.WithSettings[F, K, V]

  /** Changes serializers while retaining both signals, but omits derived `kafka.message.key` attributes for the new key
    * type. Use [[tracedWithSerializers]] to supply key-rendering evidence.
    */
  @deprecated(
    "Use tracedWithSerializers instead. withSerializers keeps tracing and metrics but drops KafkaMessageKey-based key extraction for the new key type.",
    since = "0.4.0"
  )
  override def withSerializers[K2, V2](
      key: KeySerializer[F, K2],
      value: ValueSerializer[F, V2]
  ): InstrumentedKafkaProducer[F, K2, V2]

  /** Changes serializers while retaining both signals and deriving key attributes with the new key type's evidence. */
  override def tracedWithSerializers[K2: KafkaMessageKey, V2](
      key: KeySerializer[F, K2],
      value: ValueSerializer[F, V2]
  ): InstrumentedKafkaProducer[F, K2, V2]
}

object InstrumentedKafkaProducer {
  private[otel4s] def create[F[_]: Temporal, K: KafkaMessageKey, V](
      producer: KafkaProducer.WithSettings[F, K, V],
      telemetry: KafkaTelemetry[F],
      tracing: Option[KafkaTracing[F]],
      hasMetrics: Boolean
  ): InstrumentedKafkaProducer[F, K, V] = {
    val metadata =
      if (tracing.isDefined) ProducerMetadata.Provider.fromProducer(producer)
      else ProducerMetadata.Provider.constant[F](ProducerMetadata(None))
    val operations = telemetry.producerTelemetry(metadata)
    val prepared = tracing.map(_.producer(metadata))
    val client = Option.when(tracing.nonEmpty || hasMetrics)(
      new KafkaProducerClient[F, K, V](producer, records => operations.produce(records)(producer.produce))
    )
    val injectRecord: ProducerRecord[K, V] => F[ProducerRecord[K, V]] =
      prepared.fold[ProducerRecord[K, V] => F[ProducerRecord[K, V]]](Temporal[F].pure(_))(value =>
        value.injectHeaders(_)
      )
    val injectRecords: ProducerRecords[K, V] => F[ProducerRecords[K, V]] =
      prepared.fold[ProducerRecords[K, V] => F[ProducerRecords[K, V]]](Temporal[F].pure(_))(value =>
        value.injectHeaders(_)
      )
    val runTransaction: ProducerRecords[K, V] => F[ProducerResult[K, V]] =
      client.fold[ProducerRecords[K, V] => F[ProducerResult[K, V]]](producer.produceTransactionally(_))(value =>
        value.produceTransactionally(_)
      )
    val runTransactionAndCommit: TransactionalProducerRecords[F, K, V] => F[ProducerResult[K, V]] =
      client.fold[TransactionalProducerRecords[F, K, V] => F[ProducerResult[K, V]]](
        producer.produceAndCommitTransactionally(_)
      )(value => value.produceAndCommitTransactionally(_))
    new KafkaProducerDelegate[F, K, V](producer) with InstrumentedKafkaProducer[F, K, V] {
      val underlying: KafkaProducer.WithSettings[F, K, V] = producer
      val spans: ProducerSpans[F] =
        prepared.fold(ProducerSpans.noop[F])(value => ProducerSpans(value))
      def injectHeaders(record: ProducerRecord[K, V]): F[ProducerRecord[K, V]] =
        injectRecord(record)
      def injectHeaders(records: ProducerRecords[K, V]): F[ProducerRecords[K, V]] =
        injectRecords(records)
      override def produce(records: ProducerRecords[K, V]): F[F[ProducerResult[K, V]]] =
        operations.produce(records)(underlying.produce)
      override def produceTransactionally(records: ProducerRecords[K, V]): F[ProducerResult[K, V]] =
        runTransaction(records)
      override def produceAndCommitTransactionally(
          records: TransactionalProducerRecords[F, K, V]
      ): F[ProducerResult[K, V]] =
        runTransactionAndCommit(records)
      def withSerializers[K2, V2](
          key: KeySerializer[F, K2],
          value: ValueSerializer[F, V2]
      ): InstrumentedKafkaProducer[F, K2, V2] = {
        import KafkaMessageKey.Noop._
        telemetry.producer(underlying.withSerializers(key, value))
      }
      def tracedWithSerializers[K2: KafkaMessageKey, V2](
          key: KeySerializer[F, K2],
          value: ValueSerializer[F, V2]
      ): InstrumentedKafkaProducer[F, K2, V2] =
        telemetry.producer(underlying.withSerializers(key, value))
    }
  }
}
