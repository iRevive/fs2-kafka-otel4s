# Telemetry implementation review

Reviewed implementation: `9f80ec3e0f98c9fa60c405ec39bce5cf8ddc8b0f`.
Review date: 2026-12-12. The findings below describe that snapshot. The follow-up section records the later implementation fixes and remaining upstream/release prerequisites.

Keep separate tracing and metrics artifacts, with the combined facade as an optional convenience. The shared lifecycle is a useful foundation. I would **not freeze the current implementation for binary compatibility yet**: four expectation-based probes expose concrete defects or missing enrichment, and send completion and module ownership need explicit decisions before upstream integration.

## Confirmed findings

### 1. High: a throwing finalization strategy leaks its span

Location: [`TraceOperation.scala`, completion and fallback release](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/trace/src/main/scala/fs2/kafka/otel4s/trace/internal/TraceOperation.scala#L39), and [`SpanFinalization.run`](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/trace/src/main/scala/fs2/kafka/otel4s/trace/SpanFinalization.scala#L54).

A legal custom strategy can throw while evaluating its partial function:

```scala
KafkaTracer.Config.SpanSetup.Process(
  "process orders",
  Attributes.empty,
  { case _ => throw new IllegalStateException("finalizer") }
)
```

The completion path sets `ended=true`, then constructs the finalization effect. `SpanFinalization.run` evaluates `strategy.lift(outcome)` eagerly. If that evaluation throws, execution never installs the surrounding `guarantee(span.end(...))`. Resource cleanup sees `ended=true` and skips ending the span. The fallback release path has the same construction hazard.

**Observed:** after successful processing with this strategy, `TraceForestExpectation` expected one finished process span and found zero. This is a cleanup defect, independently of whether finalizer failures should be propagated or reported.

**Fix:** suspend callback evaluation inside an effect *before* attaching the guaranteed end, in both completion and fallback cleanup. Keep the shared explicit end timestamp on normal completion. Apply the same discipline to observer callback boundaries. No new `Sync` requirement is necessary merely to defer a callback with `Concurrent`; an effectful flatMap boundary can install the guarantee first. Add permanent tests for a throwing partial-function guard/body, ordinary effect failure, and acquisition unwinding. Check success, error, and cancellation exits.

### 2. Medium: common endpoint precedence retains a stale tracing port

Location: [`KafkaTelemetry.create`](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/telemetry/src/main/scala/fs2/kafka/otel4s/KafkaTelemetry.scala#L75) and [`KafkaTracer.Config.withServerAddress`](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/trace/src/main/scala/fs2/kafka/otel4s/trace/KafkaTracer.scala#L415).

Trigger:

```scala
KafkaTelemetry.Config.default
  .withTracing(KafkaTracer.Config.default.withServerAddress("old", Some(1234)))
  .withServerAddress("new", None)
```

The metrics config replaces its endpoint with `(new, None)`. The tracing config appends the new address but appends no port attribute, leaving the old port in its attribute collection.

**Observed:** the emitted process span contains `server.address=new` and the unexpected `server.port=1234`. The exact attribute expectation fails. This contradicts the facade's common-endpoint replacement semantics and makes the two signals disagree.

**Fix:** remove both previous endpoint attributes before setting the replacement. Also state whether per-operation span setup attributes may override common endpoint defaults: those currently have higher precedence than constant attributes. Cover `Some -> None`, port replacement, and repeated endpoint configuration.

### 3. Medium: a common template disappears from multi-topic operations

Location: [`KafkaMetrics.dimensions`](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/metrics/src/main/scala/fs2/kafka/otel4s/metrics/KafkaMetrics.scala#L124).

For a batch containing `orders-a` and `orders-b`, configure both names to map to `Destination.Template("orders-{tenant}")`. The implementation checks raw topic cardinality first and never calls the mapping when more than one topic exists.

**Observed:** the process histogram has no `messaging.destination.template`, despite a shared bounded template being available. The expectation requiring that attribute fails. This is especially unfortunate for the dynamic-topic workloads the mapping API is meant to support.

**Fix:** project each distinct topic, then retain a template when every topic has the same configured template. Omit concrete names for genuinely multi-topic operations and continue omitting partition IDs across different topics. Mixed templates or an unmapped topic should omit the common destination. Preserve mapping-error containment.

### 4. Medium: successful sends discard acknowledgment metadata for metrics

Location: [`KafkaMetrics` observer acquisition](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/metrics/src/main/scala/fs2/kafka/otel4s/metrics/KafkaMetrics.scala#L147), [`KafkaRecordMetadata.producer`](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/core/src/main/scala/fs2/kafka/otel4s/internal/KafkaRecordMetadata.scala#L30), and [`ProducerSpans` result enrichment](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/trace/src/main/scala/fs2/kafka/otel4s/trace/ProducerSpans.scala#L140).

The shared completion already carries the successful `ProducerResult`, but metric dimensions are frozen from input records. Most producers leave partition selection to Kafka. For a successful single record, the span learns the assigned partition from the result while the metric does not.

**Observed:** a record without an input partition, acknowledged on partition 0, emits a bounded-topic send histogram without `messaging.destination.partition.id=0`. The expectation requiring the acknowledged partition fails. This is missing recommended enrichment, not a reason to fabricate partition labels for failed or multi-partition operations.

Java's [`KafkaProducerAttributesExtractor.onEnd`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation/kafka/kafka-clients/kafka-clients-common-0.11/library/src/main/java/io/opentelemetry/instrumentation/kafkaclients/common/v0_11/internal/KafkaProducerAttributesExtractor.java) extracts callback metadata; its metric listener merges end attributes before recording.

**Fix:** give the internal operation description a typed successful-result metadata projection, shared by adapters where appropriate. Avoid a runtime cast from the observer's arbitrary `A` to `ProducerResult`. On successful homogeneous results, derive the actual common destination/partition. Keep input metadata for errors and cancellation; suppress partitions with templates.

## Decisions to make before stabilizing the API

### 5. High priority: choose who owns physical send completion

[`OperationLifecycle.deferred`](https://github.com/iRevive/fs2-kafka-otel4s/blob/9f80ec3/modules/core/src/main/scala/fs2/kafka/otel4s/internal/OperationLifecycle.scala#L46) deliberately transfers finalization to the returned acknowledgment effect. That preserves fs2-kafka's two-stage evaluation contract, but observing the acknowledgment is different from the broker callback occurring.

| Scenario | Current library observation | Java client instrumentation |
| --- | --- | --- |
| Callback completes; caller awaits later | Includes caller delay | Ends in callback |
| Acknowledgment is abandoned | Span and duration remain unfinished | Callback can finish telemetry |
| Await is canceled while broker work continues | Cancellation wins telemetry ownership | Callback outcome owns completion |
| Concurrent/repeated awaits | First terminal await records once | One callback-owned completion |
| Batch partly submitted before failure | One logical batch outcome | Per-record send observations |

Java's [`KafkaProducerTelemetry`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation/kafka/kafka-clients/kafka-clients-2.6/library/src/main/java/io/opentelemetry/instrumentation/kafkaclients/v2_6/internal/KafkaProducerTelemetry.java) ends the instrumenter in its wrapped callback, or on synchronous send failure. fs2-kafka 4.2.1's [`produceRecord` and `produceRecords`](https://github.com/typelevel/fs2-kafka/blob/v4.2.1/modules/core/src/main/scala/fs2/kafka/KafkaProducer.scala) serialize and submit records individually, then return effects backed by their callback promises. A later serialization/submission failure can therefore follow earlier successful submissions.

Our behavior is documented and internally coherent as a *logical application send/await duration*. It is not equivalent to Java send latency. Merely giving the histogram a semconv name does not make distributions from these two layers interchangeable. Likewise, a successful send inside a transaction does not imply the transaction commits: transaction completion remains outside our send span/histogram.

**Recommendation:** before moving upstream, introduce private hooks at the actual per-record submission/callback boundary, with independent context capture/restoration and explicit ownership. Preserve the user's returned effect contract; do not solve this by spawning an internal background await. Decide whether logical await timing stays as a separately identified observation or whether callback timing becomes the primary send contract. Changing that default later is a telemetry behavior break even if all JVM signatures remain compatible.

The explicit `recordSendAttempt` hook correctly avoids guessing attempted sends from a failed batch. It is nevertheless an incomplete automatic integration: the combined producer never invokes it, and users of the facade do not receive its internal metrics handle. Do not describe the default facade as automatically providing all four metrics. Finish the real hook before promising that behavior.

### 6. High priority: move client orchestration out of tracing

The dependency graph is currently:

```text
core -> fs2-kafka
trace -> core + otel4s tracing
metrics -> core + otel4s metrics
telemetry -> trace + metrics
```

Production metrics do not depend on tracing or a Java backend. That separation is good. However, the facade implements all client operations by constructing `KafkaTracer.instrumented` and delegating to traced clients, even with tracing disabled. `ProducerSpans` and `ConsumerSpans` still own header preparation, stream processing, transactions, delivery events, and operation execution.

Consequences:

- Automatic metrics-only client binding brings in the tracing artifact. The independent metrics artifact exposes explicit wrappers instead.
- The combined factory statically requires both providers, `ContextManager`, and key rendering evidence even when tracing is disabled. Disabled providers are not initialized, but unavailable capabilities still prevent compilation.
- Future raw send/poll hooks would have to enter through tracing-owned orchestration or duplicate it. Adding another observer should not require maintaining a second client wrapper.

**Recommendation:** put the single client-operation owner in a neutral internal module, with tracing and metrics as adapters. The facade assembles adapters; neither signal owns the raw business effect. Keep `ContextManager` an implicit capability and keep context storage application-owned. This is an internal refactor, not a request for a public generic observer SPI or compatibility-only overloads. Standalone capability-specific factories remain useful.

### 7. Medium: define coordination across instrumentation layers

Within one managed consumer path, explicit delivery counting and the short receive boundary are sound. Processing retries do not automatically become redeliveries. The separate producer handle also prevents casually passing it back as a raw producer subtype.

There is no coordination protocol across an explicit metrics wrapper, a traced raw client, a combined facade, a future fs2 internal hook, or an active Java agent. Adding lower-level instrumentation later can double-record send/process durations or count the same delivery twice. Parent links and matching scope names do not establish ownership.

Java has explicit, opt-in [`MessagingTelemetryState`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation-api-incubator/src/main/java/io/opentelemetry/instrumentation/api/incubator/semconv/messaging/internal/MessagingTelemetryState.java) coordination, and [`KafkaInstrumenterFactory`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation/kafka/kafka-clients/kafka-clients-common-0.11/library/src/main/java/io/opentelemetry/instrumentation/kafkaclients/common/v0_11/internal/KafkaInstrumenterFactory.java) coordinates consumed-message counting across receive and processing. This is not universal deduplication of unrelated nested instrumentations.

**Recommendation:** specify which layer owns each signal and give future hooks private per-operation/per-delivery provenance. Do not deduplicate by message equality or offsets: retries and true redeliveries are different events. Do not depend on Java instrumentation's private context keys. Agent interoperability needs an integration test or an explicit operational limitation; it has not been tested here.

### 8. Medium: disabled metrics still cause eager metadata work

For example, `ConsumerSpans.receive` builds neutral operation metadata and groups every record into delivery counts before calling a no-op observer. Tracing-only consumers therefore pay for the added vector/grouping pass. Producer paths also construct neutral metadata before the no-op observer can reject it.

This is a code-path observation, not a measured performance regression. The protocol's `enabled(Receive)=false` means “no receive-duration observer,” so it cannot also answer whether delivery counts are enabled.

**Recommendation:** make metadata/event payload construction lazy, or expose distinct internal requirements for operation timing and delivery counting. Benchmark a large tracing-only chunk and both-signals-disabled paths before upstreaming. Avoid publishing this requirements protocol prematurely.

### 9. Medium: finalization events use a different end-time boundary

This is a source-inspection finding, not one of the four executed probes. `OperationObserver.resource` freezes the operation end before observers record. Metrics complete first, then `SpanFinalization.run` calls `span.recordException` or the untimestamped `span.addEvent`, and finally the span ends with the earlier frozen timestamp. A slow metric write or diagnostic sink can therefore place finalization events noticeably after the span's reported end.

This does not establish that an exporter will reject the span; it is a timing consistency issue to decide explicitly. User-created application events are a separate concern. For library-owned completion events, define whether the event describes the business completion instant or the later recording instant.

**Recommendation:** pass the shared completion time into the trace finalization interpreter and timestamp completion events deliberately. The [otel4s 1.2.0 span API](https://github.com/typelevel/otel4s/blob/v1.2.0/core/trace/src/main/scala/org/typelevel/otel4s/trace/Span.scala) exposes a timestamped `addEvent`, but its public `recordException` operation has no explicit timestamp parameter. That limitation needs an upstream API improvement or a deliberate exception-event implementation/policy; do not solve it by reaching into a Java-specific backend. Cover delayed metric recording and error finalization in a timestamp expectation test.

## Binary compatibility and evolution

The new sealed configs with private implementations, private finalization variants, and limited client handles avoid exposing large public case-class constructors. The new `SpanFinalization` algebra also keeps span end ownership out of user callbacks. These are useful decisions to retain.

The remaining commitments need care:

| Surface | Risk | Action before a stable release line |
| --- | --- | --- |
| Cross-artifact `private[otel4s]` bridge | Scala access restriction does not erase JVM linkage between core, trace, metrics, and facade. `javap` shows public JVM methods for the bridge and `KafkaMetrics.observation`. Mixed artifact versions can still link against an incompatible internal signature. | Treat these internal cross-module signatures as a compatibility boundary, or establish an enforceable module alignment strategy. Lockstep publication alone does not force lockstep resolution. |
| Tracing factory capabilities | Adding `Clock[F]` changes method descriptors; future extra implicit capabilities do the same. | Settle the minimal capability requirements now. Do not add a separately allocated context store to avoid a bound. |
| Finalization strategy | Replacing `PartialFunction[ExitCase, SpanFinalizer]` with `PartialFunction[ExitCase, SpanFinalization]` changes the contract despite identical erased `PartialFunction` parameter shape. Old compiled callbacks can return the wrong algebra and fail at runtime. | Treat as an intentional source/runtime binary break; a descriptor-oriented check alone is insufficient evidence of safety. Keep migration notes. |
| Public finalization API | This duplicates part of otel4s's algebra; timestamped events and some overloads are not yet exposed. | Choose and document the intended supported subset. Additive factories are possible later; avoid exposing constructors/interpreters or unrestricted span-ending callbacks. |
| Public `Destination.Name/Template` case classes | Constructors, extractors, and `copy` become public commitments. | Keep these values minimal and fixed. Put future policy/options on opaque configuration, rather than adding case-class parameters. |
| Producer handle and upstream APIs | The facade handle is not a `KafkaProducer`, so upstream pipes and `imapK` do not accept it directly. Using `underlying` loses telemetry. | Decide the intended integration shape now. Retaining a limited handle can be coherent, but add idiomatic stream/effect adapters where needed instead of requiring escape to raw clients. |
| Moving repositories/artifact coordinates | A repo move alone need not change binary names; a package rename does. Duplicate classes across old/new artifacts are another migration risk. | Preserve fully qualified names where feasible. Design artifact relocation/transition deliberately and test downstream precompiled clients. |
| Telemetry schema | Messaging conventions remain in development. Raw metric keys are currently private, which is good; no schema URL is attached by these factories. Java sets a messaging schema URL. | Keep schema selection/projection internal, state the supported convention version, and define the telemetry migration policy separately from Scala ABI policy. |

The Scala [binary compatibility guidance](https://docs.scala-lang.org/overviews/core/binary-compatibility-for-library-authors.html) explains why class/method signatures and case-class shape matter. In this build, `mimaPreviousArtifacts` is empty for **all four modules**. The workflow's MiMa task currently provides no comparison against previous artifacts. Before claiming compatibility, configure real baselines per published module and include a downstream precompiled-consumer test plus mixed-module linkage checks. These should accompany the behavioral telemetry tests, not replace them.

## Comparison and retained behavior

The [messaging metrics conventions](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-metrics/) are still in development. They distinguish processing from client-operation duration, recommend matching span/metric durations and the explicit buckets, constrain destination cardinality, and describe attempted sends and delivered messages. Our instrument names, units, bucket boundaries, required operation/system labels, and default shared outcome classification align with those points. Names being omitted until boundedness is configured is a conservative policy; it is not itself a defect. The template and acknowledgment findings above concern information that *is* available.

Java's [`MessagingProducerMetrics`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation-api-incubator/src/main/java/io/opentelemetry/instrumentation/api/incubator/semconv/messaging/MessagingProducerMetrics.java), [`MessagingConsumerMetrics`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation-api-incubator/src/main/java/io/opentelemetry/instrumentation/api/incubator/semconv/messaging/MessagingConsumerMetrics.java), and [`MessagingProcessMetrics`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation-api-incubator/src/main/java/io/opentelemetry/instrumentation/api/incubator/semconv/messaging/MessagingProcessMetrics.java) use shared start/end listener data and merge end attributes before measurement. Our observer ordering similarly records metrics while the trace scope is active, then ends the span with the same frozen timestamp. We additionally isolate recording/diagnostic errors and avoid retries after a possibly successful write.

Our explicit handler effects can observe asynchronous completion, failure, and cancellation directly. Java's generic client instrumentation uses record iteration boundaries; its [`TracingIterator`](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation/kafka/kafka-clients/kafka-clients-common-0.11/library/src/main/java/io/opentelemetry/instrumentation/kafkaclients/common/v0_11/internal/TracingIterator.java) ends processing on iterator advancement or wrapped callback completion. That heuristic should not replace explicit effect ownership in fs2.

Omitting poll latency is deliberate: this wrapper sees delivered chunks, not the actual Java poll interval. Java's [Kafka library documentation](https://github.com/open-telemetry/opentelemetry-java-instrumentation/blob/89cd5165f78ba4e0ba6712d7570b528e8692ac8f/instrumentation/kafka/kafka-clients/kafka-clients-2.6/library/README.md) likewise distinguishes interceptor coverage from full client timing, and separately exposes the native Kafka metric reporter. The reporter adapter remains a separate feature; it should not be folded into operation observers.

Custom span finalization may intentionally override trace presentation while metrics retain the business outcome. Keep that escape hatch explicit: default classifiers should agree, while custom overrides are the caller's responsibility. The cancellation value `canceled` is our documented policy, not a uniquely mandated Kafka classification.

## Validation and next implementation order

The committed implementation passed:

- `+trace/test`: 164 tests on each supported Scala version.
- `+core/test`: 28 on each version.
- `+metrics/test`: 22 on each version.
- `+telemetry/test`: 12 on each version.
- `scalafmtAll`, `scalafmtCheckAll`, `scalafmtSbtCheck`, and `headerCheckAll`.
- `site/mdoc`, `+trace/doc`, `+metrics/doc`, and `+telemetry/doc`.
- `githubWorkflowCheck` and `+makePom`.
- Node documentation tests: 27 passed, using the installed Nix Node executable.

`site/mdoc` has one remaining link warning in the pre-existing untracked metrics implementation plan (`getting-started/metrics.md`). The new public examples compile without warnings. Validation ran on Java 21; CI uses Java 17. No live Kafka integration, performance benchmark, or Java-agent coexistence test ran.

After the commit, four isolated Scala 2.13 review probes intentionally checked the missing guarantees above. **All four failed**, confirming the findings. They use the otel4s expectation APIs; they are outside normal source directories, so they do not change the committed test suite. Their source and output are available locally at `/private/tmp/kafka-telemetry-review/tests/KafkaTelemetryReviewSuite.scala` and `/private/tmp/kafka-telemetry-review/probes.log`. Re-run with:

```text
sbt 'set telemetry / Test / unmanagedSourceDirectories += file("/private/tmp/kafka-telemetry-review/tests")' 'telemetry/testOnly *KafkaTelemetryReviewSuite'
```

Recommended order:

1. Fix span cleanup and endpoint replacement; promote their probes into permanent tests.
2. Add common-template projection and successful-result metric enrichment.
3. Settle callback versus logical-await timing and implement private upstream send/poll hooks with explicit signal ownership.
4. Move orchestration behind a neutral internal boundary and settle the public handle integration shape.
5. Establish real compatibility baselines and downstream linkage tests, then freeze the API.

## Follow-up implementation

The four reproduced findings are now fixed and their probes are permanent passing regression tests. The follow-up also implements the supporting ownership changes that can be made in this repository:

| Finding | Follow-up status |
| --- | --- |
| 1: finalizer leaks | Fixed. Strategy guards/bodies, result annotation, acquisition unwinding, and synchronous observer callback failures cannot skip owned cleanup. |
| 2: stale server port | Fixed. Replacing the constant endpoint removes both old endpoint attributes. Per-operation trace attributes retain their documented precedence. |
| 3: common template | Fixed. All distinct topics are projected; a shared template is retained, while mixed, missing, or concrete multi-topic mappings remain omitted. |
| 4: acknowledgment dimensions | Fixed. A typed successful-result projection enriches send dimensions without casts. Missing results retain input metadata. |
| 5: physical completion | Upstream prerequisite. The existing logical submission/await contract remains explicit and unchanged; no background acknowledgment is introduced. |
| 6: orchestration ownership | Moved into core. `KafkaOperationRunner` owns regular/deferred execution, `KafkaProducerClient` owns transactions, and `KafkaConsumerClient` owns managed delivery/processing/commits. Signal adapters prepare observers. `KafkaMetrics` now binds clients directly without tracing capabilities or key evidence. The facade does not construct tracing adapters when tracing is disabled. |
| 7: duplicate instrumentation | Known producer bindings are rejected before another lifecycle owner is installed, including bindings hidden behind library no-op wrappers. Delivery remains explicitly owned. Arbitrary external wrappers and Java-agent coexistence still require upstream coordination and integration testing. |
| 8: disabled metadata work | Operation metadata and delivery payloads are lazy. Disabled metrics do not project dimensions or group delivery records. An allocation benchmark remains an upstream integration prerequisite. |
| 9: completion event time | Policy clarified after the initial fix: events and exceptions use backend recording time, independently of operation end. Custom exception serialization and forced event timestamps were removed. A controlled backend clock verifies that event time can differ from the shared span-end/metric boundary; unsampled spans still skip stack-trace rendering. |

Metric write construction is also suspended inside the recording error handler, so both synchronous construction errors and failed write effects are contained and diagnosed without replacing business results. Instrument creation errors remain visible.

The consumer handle keeps its existing fully qualified name, but now resides in the core artifact so standalone metrics can expose it. New internal cross-module signatures intentionally break compatibility with the earlier 0.4 development snapshot: do not mix these development artifact sets. Root release notes describe the migration and remain local as requested.

A strict `compatibilityCheck` task now refuses an empty baseline rather than reporting a meaningless success. The [compatibility policy](compatibility-policy.md) describes selecting an actual published baseline and the downstream precompiled-consumer and mixed-module checks required before a compatibility promise. A released baseline, physical send/poll hooks inside fs2-kafka, and agent coexistence testing cannot be supplied by an adapter around the current external client API.

Follow-up validation passed on Scala 2.13.18 and 3.3.7: core 29, trace 174, metrics 28, and telemetry 19 tests per version (500 total). Formatting, headers, compiled public examples, all four modules' Scaladoc, generated workflow checks, and POM generation passed. Packaged artifacts contain no duplicate classes; the consumer API appears only in core, and metrics production dependencies contain neither tracing nor a Java backend. The strict compatibility gate was exercised and failed as intended because no baseline is configured. This is not a binary compatibility result. The existing untracked draft-link warning remains; live Kafka, Java-agent integration, allocation benchmarks, and Java 17 validation did not run.

### Two-level API follow-up

`KafkaMetrics` now separates factory/client binding from `ProducerMetrics` and
`ConsumerMetrics` operation handles. Consumer group is bound once; metrics-only
handles require no tracing identity or key renderer. `KafkaTelemetry` similarly
exposes `ProducerTelemetry` and `ConsumerTelemetry` using explicit metadata providers.
Its high-level clients delegate through those handles to the existing shared lifecycle,
rather than composing separately owned tracing and metrics wrappers. The old internal
tracing-to-consumer facade bridge was removed. These changes are intentional 0.4
source/binary changes, documented in the uncommitted root release draft.

Validation for this follow-up passed on Scala 2.13.18 and 3.3.7: 174 tracing,
30 metrics, and 38 combined-telemetry tests per version (484 executions total).
Formatting, sbt formatting, license headers, mdoc examples, and cross-version
trace/metrics/telemetry Scaladoc generation passed. Mdoc retains the existing broken
link warning in the untracked metrics implementation plan. No live Kafka/agent
integration tests or binary compatibility baseline checks were run for this follow-up.
