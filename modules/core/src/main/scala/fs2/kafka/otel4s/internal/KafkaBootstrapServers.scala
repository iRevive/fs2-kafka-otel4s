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

/** Extracts a logical endpoint from the first bootstrap server, shared by tracing and metrics configuration. */
private[otel4s] object KafkaBootstrapServers {
  def parse(bootstrapServers: String): Option[(String, Option[Int])] = {
    bootstrapServers.split(",").headOption.map(_.trim).filter(_.nonEmpty).map { firstServer =>
      firstServer.split(":") match {
        case Array(host, portStr) =>
          portStr.toIntOption match {
            case Some(port) => (host, Some(port))
            case None       => (firstServer, None)
          }
        case Array(host) => (host, None)
        case _           => (firstServer, None)
      }
    }
  }
}
