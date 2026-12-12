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

import java.io.{PrintWriter, StringWriter}
import scala.concurrent.duration.FiniteDuration

import cats.Semigroup
import cats.effect.{MonadCancelThrow, Resource}
import cats.syntax.all._
import org.typelevel.otel4s.{Attribute, Attributes}
import fs2.kafka.otel4s.internal.OperationOutcome
import org.typelevel.otel4s.trace.{Span, SpanContext, SpanFinalizer, StatusCode}

/** Span updates applied on operation completion. The library retains exclusive ownership of the end timestamp. Unlike
  * an unrestricted callback, these updates cannot end the span or run arbitrary effects. Operation completion events,
  * including exception events, use the same frozen end timestamp as the operation span and duration measurement.
  * Exceptions thrown while selecting updates still propagate, but cannot skip ending the owned span.
  */
sealed trait SpanFinalization

object SpanFinalization {
  type Strategy = PartialFunction[Resource.ExitCase, SpanFinalization]

  private final case class ExceptionUpdate(error: Throwable) extends SpanFinalization
  private final case class StatusUpdate(code: StatusCode, description: Option[String]) extends SpanFinalization
  private final case class AttributesUpdate(attributes: Attributes) extends SpanFinalization
  private final case class NameUpdate(name: String) extends SpanFinalization
  private final case class EventUpdate(name: String, attributes: Attributes) extends SpanFinalization
  private final case class LinkUpdate(context: SpanContext, attributes: Attributes) extends SpanFinalization
  private final case class Combined(left: SpanFinalization, right: SpanFinalization) extends SpanFinalization

  def recordException(error: Throwable): SpanFinalization = ExceptionUpdate(error)
  def setStatus(code: StatusCode): SpanFinalization = StatusUpdate(code, None)
  def setStatus(code: StatusCode, description: String): SpanFinalization = StatusUpdate(code, Some(description))
  def addAttribute[A](attribute: Attribute[A]): SpanFinalization = AttributesUpdate(Attributes(attribute))
  def addAttributes(attributes: Attributes): SpanFinalization = AttributesUpdate(attributes)
  def updateName(name: String): SpanFinalization = NameUpdate(name)
  def addEvent(name: String, attributes: Attributes = Attributes.empty): SpanFinalization =
    EventUpdate(name, attributes)
  def addLink(context: SpanContext, attributes: Attributes = Attributes.empty): SpanFinalization =
    LinkUpdate(context, attributes)

  implicit val semigroup: Semigroup[SpanFinalization] = new Semigroup[SpanFinalization] {
    def combine(left: SpanFinalization, right: SpanFinalization): SpanFinalization = Combined(left, right)
  }

  private[trace] def run[F[_]: MonadCancelThrow](
      span: Span[F],
      strategy: Strategy,
      outcome: Resource.ExitCase,
      timestamp: Option[FiniteDuration]
  ): F[Unit] = {
    def applyUpdate(update: SpanFinalization): F[Unit] = update match {
      case ExceptionUpdate(error) =>
        timestamp.fold(span.recordException(error))(time =>
          span.isRecording.flatMap {
            case true  => span.addEvent("exception", time, exceptionAttributes(error))
            case false => MonadCancelThrow[F].unit
          }
        )
      case StatusUpdate(code, Some(description)) => span.setStatus(code, description)
      case StatusUpdate(code, None)              => span.setStatus(code)
      case AttributesUpdate(attributes)          => span.addAttributes(attributes)
      case NameUpdate(name)                      => span.updateName(name)
      case EventUpdate(name, attributes)         =>
        timestamp.fold(span.addEvent(name, attributes))(time => span.addEvent(name, time, attributes))
      case LinkUpdate(context, attributes) => span.addLink(context, attributes)
      case Combined(left, right)           => applyUpdate(left) *> applyUpdate(right)
    }
    MonadCancelThrow[F].unit.flatMap { _ =>
      if (span.backend.meta.isEnabled) strategy.lift(outcome).fold(MonadCancelThrow[F].unit)(applyUpdate)
      else MonadCancelThrow[F].unit
    }
  }

  // The backend recordException API has no explicit timestamp. Build the standard exception event through the
  // portable span API so recording/diagnostic overhead cannot move it beyond the shared operation end.
  private def exceptionAttributes(error: Throwable): Attributes = {
    val stack = new StringWriter
    val writer = new PrintWriter(stack)
    error.printStackTrace(writer)
    writer.flush()
    Attributes(
      Attribute("exception.type", OperationOutcome.failureType(error)),
      Attribute("exception.stacktrace", stack.toString)
    ) ++ Option(error.getMessage).map(message => Attribute("exception.message", message))
  }

  // Create spans have no matching metric. Their resource-managed preparation lifecycle can use the public otel4s
  // interpreter while operation spans use the same updates with explicit shared end timestamps.
  private[trace] def toOtel(strategy: Strategy): SpanFinalizer.Strategy = strategy.andThen { update =>
    def convert(value: SpanFinalization): SpanFinalizer = value match {
      case ExceptionUpdate(error)                => SpanFinalizer.recordException(error)
      case StatusUpdate(code, Some(description)) => SpanFinalizer.setStatus(code, description)
      case StatusUpdate(code, None)              => SpanFinalizer.setStatus(code)
      case AttributesUpdate(attributes)          => SpanFinalizer.addAttributes(attributes)
      case NameUpdate(name)                      => SpanFinalizer.updateName(name)
      case EventUpdate(name, attributes)         => SpanFinalizer.addEvent(name, attributes)
      case LinkUpdate(context, attributes)       => SpanFinalizer.addLink(context, attributes)
      case Combined(left, right)                 => convert(left) |+| convert(right)
    }
    convert(update)
  }
}
