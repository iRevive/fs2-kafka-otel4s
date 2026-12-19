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

import munit.FunSuite

final class KafkaBootstrapServersSuite extends FunSuite {
  test("parseBootstrapServers selects the first server and parses its port") {
    assertEquals(
      KafkaBootstrapServers.parse("kafka-1.internal:9092,kafka-2.internal:9093"),
      Some(("kafka-1.internal", Some(9092)))
    )
  }

  test("parseBootstrapServers leaves the port unset when it is not provided") {
    assertEquals(
      KafkaBootstrapServers.parse("kafka.internal"),
      Some(("kafka.internal", None))
    )
  }

  test("parseBootstrapServers returns None for an empty string") {
    assertEquals(KafkaBootstrapServers.parse(""), None)
  }

}
