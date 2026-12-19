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

/** The boundary represented by a measurement. Submission and explicit attempt counts share an instrument but have
  * different ownership and metadata; neither implies successful broker delivery.
  */
sealed trait Measurement

object Measurement {
  case object SendDuration extends Measurement
  case object ProcessDuration extends Measurement
  case object CommitDuration extends Measurement
  case object SubmittedMessages extends Measurement
  case object SendAttempt extends Measurement
  case object DeliveredMessages extends Measurement
}
