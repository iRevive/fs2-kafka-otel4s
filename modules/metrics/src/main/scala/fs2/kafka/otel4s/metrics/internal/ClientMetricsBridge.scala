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

package fs2.kafka.otel4s.metrics
package internal

import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import cats.effect.Sync
import cats.effect.std.Dispatcher
import cats.syntax.all._
import org.apache.kafka.common.MetricName
import org.apache.kafka.common.metrics.KafkaMetric
import org.apache.kafka.common.metrics.stats.{CumulativeCount, CumulativeSum}
import org.typelevel.otel4s.metrics.{Meter, ObservableMeasurement}
import org.typelevel.otel4s.{Attribute, Attributes}

/** Maps Kafka client metrics to otel4s observable instruments.
  *
  * Mirrors the mapping of the OpenTelemetry Java `kafka-clients` metrics reporter: a metric in a `consumer` or
  * `producer` group becomes `kafka.<group>.<name>` with `-` replaced by `_`, cumulative sums and counts become double
  * counters, other measurables become double gauges, and metric tags become attributes. One observable instrument is
  * registered per instrument name and reads the current Kafka metrics in its callback.
  *
  * Kafka calls the reporter on its own threads, so state changes are synchronous and instruments are created through a
  * [[cats.effect.std.Dispatcher]].
  */
private[otel4s] final class ClientMetricsBridge[F[_]](meter: Meter[F], dispatcher: Dispatcher[F])(implicit
    F: Sync[F]
) extends ClientMetricsBridge.Sink {

  import ClientMetricsBridge._

  private val instruments = new ConcurrentHashMap[Descriptor, F[Unit]]()
  private val descriptions = new ConcurrentHashMap[String, String]()
  private val lock = new AnyRef
  @volatile private var entries: Vector[Entry] = Vector.empty
  @volatile private var closed = false

  def metricChange(owner: AnyRef, metric: KafkaMetric, clusterId: () => Option[String]): Unit =
    toEntry(owner, metric, clusterId).foreach { entry =>
      lock.synchronized {
        entries = entries.filterNot { current =>
          (current.owner eq owner) && (
            current.name == entry.name ||
              (current.descriptor == entry.descriptor &&
                entry.attributeKeys.size > current.attributeKeys.size &&
                current.attributeKeys.subsetOf(entry.attributeKeys))
          )
        } :+ entry
      }
      ensureInstrument(entry.descriptor)
    }

  def metricRemoval(owner: AnyRef, name: MetricName): Unit =
    lock.synchronized {
      entries = entries.filterNot(current => (current.owner eq owner) && current.name == name)
    }

  def removeAll(owner: AnyRef): Unit =
    lock.synchronized {
      entries = entries.filterNot(_.owner eq owner)
    }

  def close: F[Unit] =
    F.delay {
      lock.synchronized {
        closed = true
        entries = Vector.empty
      }
      val finalizers = instruments.values().asScala.toList
      instruments.clear()
      finalizers
    }.flatMap(_.sequence_)

  private def ensureInstrument(descriptor: Descriptor): Unit =
    if (!closed && !instruments.containsKey(descriptor)) {
      try {
        instruments.computeIfAbsent(descriptor, d => dispatcher.unsafeRunSync(register(d).allocated.map(_._2)))
        ()
      } catch {
        // The dispatcher is closed once the owning resource is released.
        case NonFatal(_) => ()
      }
    }

  private def register(descriptor: Descriptor) = {
    val callback: ObservableMeasurement[F, Double] => F[Unit] = measurement =>
      F.defer {
        entries
          .filter(_.descriptor == descriptor)
          .flatMap(entry => entry.value.map(_ -> entry.measuredAttributes).toList)
          .traverse_ { case (value, attributes) => measurement.record(value, attributes) }
      }

    if (descriptor.counter)
      meter
        .observableCounter[Double](descriptor.name)
        .withDescription(descriptor.description)
        .createWithCallback(callback)
        .void
    else
      meter
        .observableGauge[Double](descriptor.name)
        .withDescription(descriptor.description)
        .createWithCallback(callback)
        .void
  }

  private def toEntry(owner: AnyRef, metric: KafkaMetric, clusterId: () => Option[String]): Option[Entry] =
    for {
      measurable <- Try(metric.measurable()).toOption.flatMap(Option(_))
      metricName = metric.metricName()
      group <- Groups.find(metricName.group().contains(_))
    } yield {
      val name = s"kafka.$group.${metricName.name().replace("-", "_")}"
      val description = descriptions.computeIfAbsent(name, _ => metricName.description())
      val counter = CounterTypes.contains(measurable.getClass)
      Entry(owner, metricName, Descriptor(name, description, counter), metric, clusterId)
    }

}

private[otel4s] object ClientMetricsBridge {

  /** The side-effecting view used by the Kafka reporter. */
  trait Sink {
    def metricChange(owner: AnyRef, metric: KafkaMetric, clusterId: () => Option[String]): Unit
    def metricRemoval(owner: AnyRef, name: MetricName): Unit
    def removeAll(owner: AnyRef): Unit
  }

  private val Groups = List("consumer", "producer")

  private val CounterTypes: Set[Class[?]] = Set(classOf[CumulativeSum], classOf[CumulativeCount])

  private val ClusterIdKey = "messaging.kafka.cluster.id"

  final case class Descriptor(name: String, description: String, counter: Boolean)

  final case class Entry(
      owner: AnyRef,
      name: MetricName,
      descriptor: Descriptor,
      metric: KafkaMetric,
      clusterId: () => Option[String]
  ) {

    val attributes: Attributes =
      name.tags().asScala.foldLeft(Attributes.empty) { case (acc, (k, v)) => acc + Attribute(k, v) }

    val attributeKeys: Set[String] = name.tags().keySet().asScala.toSet

    def measuredAttributes: Attributes =
      clusterId().fold(attributes)(id => attributes + Attribute(ClusterIdKey, id))

    def value: Option[Double] =
      Try(metric.measurable().measure(metric.config(), System.currentTimeMillis())).toOption

  }

}
