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

import scala.jdk.CollectionConverters._

import cats.effect.{IO, Resource}
import io.opentelemetry.sdk.metrics.data.{MetricData, MetricDataType}
import munit.CatsEffectSuite
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit

trait KafkaMetricsTestSupport extends CatsEffectSuite {

  /** A flattened metric point: histograms report their count in `value`. */
  final case class Point(attributes: Map[String, String], value: Double)

  final case class Metric(
      name: String,
      unit: String,
      description: String,
      tpe: MetricDataType,
      points: List[Point],
      boundaries: List[Double]
  ) {
    def point(attributes: Map[String, String]): Option[Point] =
      points.find(_.attributes == attributes)
  }

  def testkit: Resource[IO, OtelJavaTestkit[IO]] =
    OtelJavaTestkit.inMemory[IO]()

  def collect(testkit: OtelJavaTestkit[IO]): IO[Map[String, Metric]] =
    testkit.collectMetrics.map(_.map(toMetric).filter(_.points.nonEmpty).map(m => m.name -> m).toMap)

  private def toMetric(data: MetricData): Metric = {
    def attrs(a: io.opentelemetry.api.common.Attributes): Map[String, String] =
      a.asMap().asScala.map { case (k, v) => k.getKey -> v.toString }.toMap

    data.getType match {
      case MetricDataType.HISTOGRAM =>
        val points = data.getHistogramData.getPoints.asScala.toList
        Metric(
          data.getName,
          data.getUnit,
          data.getDescription,
          data.getType,
          points.map(p => Point(attrs(p.getAttributes), p.getCount.toDouble)),
          points.headOption.map(_.getBoundaries.asScala.toList.map(_.doubleValue)).getOrElse(Nil)
        )
      case MetricDataType.LONG_SUM =>
        Metric(
          data.getName,
          data.getUnit,
          data.getDescription,
          data.getType,
          data.getLongSumData.getPoints.asScala.toList.map(p => Point(attrs(p.getAttributes), p.getValue.toDouble)),
          Nil
        )
      case MetricDataType.DOUBLE_SUM =>
        Metric(
          data.getName,
          data.getUnit,
          data.getDescription,
          data.getType,
          data.getDoubleSumData.getPoints.asScala.toList.map(p => Point(attrs(p.getAttributes), p.getValue)),
          Nil
        )
      case MetricDataType.DOUBLE_GAUGE =>
        Metric(
          data.getName,
          data.getUnit,
          data.getDescription,
          data.getType,
          data.getDoubleGaugeData.getPoints.asScala.toList.map(p => Point(attrs(p.getAttributes), p.getValue)),
          Nil
        )
      case other =>
        Metric(data.getName, data.getUnit, data.getDescription, other, Nil, Nil)
    }
  }

  val SemconvBoundaries: List[Double] =
    List(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)

}
