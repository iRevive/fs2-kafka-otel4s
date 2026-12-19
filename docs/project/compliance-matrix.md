# Compliance Matrix

This matrix records the implemented producer behavior and the application-level consumer and metric boundaries.

It is intentionally scoped:

- it compares this repository against the OpenTelemetry messaging/propagation spec points that are relevant to the current code
- it compares against the Kafka-specific OpenTelemetry Java instrumentation behaviors we explicitly use as references
- it is not a claim of full parity with the whole `opentelemetry-java-instrumentation` Kafka stack, which also covers consumer flows and internal behaviors outside this module

Legend:

- `Match`: current behavior aligns with the reference
- `Partial`: current behavior aligns in spirit but not in total scope
- `N/A`: the reference does not expose a directly comparable behavior for this case
- `Intentional divergence`: we knowingly chose a different behavior

| Area | OTel spec | otel-java-instrumentation Kafka | This repo | Status | Notes |
| --- | --- | --- | --- | --- | --- |
| Producer and consumer scope | Messaging conventions cover producer and consumer spans | Kafka instrumentation covers producer and consumer | Producer sends, consumer delivery, processing, and commits | Partial | Application delivery is observed; Java poll timing and native client statistics are outside this API. |
| Injection on traced send | A record trace context should be propagated with the message | Kafka instrumentation injects via Kafka header setter | Traced `produce` injects automatically | Match | OpenTelemetry calls this the message creation context. Normal traced sends do not require manual `injectHeaders`. |
| Manual `injectHeaders` helper | Not required, but compatible with propagation model | No equivalent public helper in the compared Kafka helper classes | Explicit helper exists | N/A | Convenience API for decoupled record preparation/publish flows. |
| Overwrite policy for injected propagation headers | Not prescribed generically | `KafkaHeadersSetter` removes matching key then adds one new value | Same behavior | Match | Existing values for the injected key are replaced when we inject. |
| Duplicate propagation header extraction | Generic propagator contract says `Get` returns the first value | `KafkaConsumerRecordGetter.get` uses the last matching header; `getAll` preserves all values in order | Last matching value wins | Match Java / Intentional divergence from generic default | Deliberate Kafka compatibility choice. For duplicate `traceparent`-style keys, the most recently injected header is authoritative. |
| Null-valued propagation headers | Not specifically prescribed | Kafka getter skips null-valued headers | Getter skips trailing null values for duplicate keys | Match Java | Defensive interoperability behavior for externally produced Kafka headers. A trailing null causes reinjection of the current context rather than preservation of an earlier duplicate. |
| Multi-value propagation extraction (`getAll`-style) | Generic propagator contract defines `GetAll` for ordered multi-value access | Kafka Java getter exposes both `get` and `getAll` | Only single-value `get` semantics are available through the current carrier instance | Partial / Intentional divergence | `otel4s` `TextMapGetter` for this integration exposes `get` and `keys`, not `getAll`, so we intentionally stabilize last-value extraction and document it rather than claim full multi-value parity. |
| Single-message send attributes | `messaging.system.name`, operation attrs, destination name, and canonical key are required/recommended on applicable spans | Producer attributes getter exposes system, destination, client id | Emitted for single-message sends | Match | `kafka.message.key` is only emitted when the key has a canonical string form. |
| Batch message count | Should be set for batch operations and not for single-message operations | Kafka producer helper returns no batch count because the Java producer API being instrumented is single-record | Emitted only for actual batches | Match spec / N/A for Java | This repo exposes batch APIs directly via `ProducerRecords`. |
| Batch create/send structure | Batch-oriented APIs are recommended to create per-message `create` spans plus a linked `send` span | Not directly comparable in the Kafka Java producer helper classes we use as reference | Implemented | Match spec / N/A for Java | For batch sends we create per-record `create` spans and a linked batch `send` span. |
| Existing record trace context preservation | Existing trace context in the message headers should be preserved | Not directly compared from the referenced helper classes | Implemented | Match spec / Match Java extraction choice | If a record already carries recognized propagation headers, we preserve them. If duplicates exist, preservation follows the same last-header authority rule as Kafka Java instrumentation. |
| Server endpoint attributes | `server.address` / `server.port` should describe the logical broker/service when available | Not inferred by the compared helper classes | Explicit opt-in via config | Partial | We require the user to provide logical endpoint metadata explicitly. |
| Failed send error reporting | Span error information should be recorded, including `error.type` | Comparable behavior exists in full instrumentation, but is not part of the specific helper classes compared here | `error.type` and error status are emitted | Match spec | Covered by tests for failed send completion. |
| Two-stage `produce` contract | Spec does not discuss fs2-kafka’s outer/inner effect shape | Java producer API does not expose an equivalent staged outer/inner effect | Traced `produce` preserves the two-stage contract | N/A | If the returned inner await effect is dropped, send-span finalization is delayed; this is a repo-specific caveat. |

## Consumer and metrics coverage

These boundaries describe the implementation and its tests; they do not claim
parity with all Java client instrumentation internals.

| Boundary | Current behavior | Verification |
| --- | --- | --- |
| Managed delivery | Counts each delivered record before handlers; receive spans finish before managed processing | Consumer orchestration and combined consumer suites |
| Processing | Record or batch handler duration; processing alone does not count delivery or commit | Metrics and combined consumer suites |
| Offset commits | Measures actual commit effects after batching, preserving each original committer | Commit batching and combined consumer suites |
| Logical send | Submission through first observed terminal await; repeated awaits retain business semantics | Producer lifecycle and combined producer suites |
| Sent messages | Successful outer submissions count immediately; failed/canceled submissions omit unknown partial sends | Producer submission suite using fs2-kafka and MockProducer |
| Per-record outcomes | Explicit hook for separately owned physical sends; no automatic callback adapter | Metrics client and instrument suites |
| Naming and dimensions | Generated experimental specifications plus independent literal-name expectations | MessagingMetricSpecSuite and tracing expectation suites |
| Java poll and native statistics | Not implemented | Not advertised as measured |

See the [metrics reference](../reference/metrics.md) for coverage limits.
