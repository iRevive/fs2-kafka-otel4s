# Telemetry compatibility policy

The 0.4 development work permits intentional API breaks. New core, metrics, and
combined artifacts have no released baseline yet. An empty MiMa baseline is not a
successful compatibility check.

Each published module now provides `compatibilityCheck`. The task fails when
`mimaPreviousArtifacts` is empty, and otherwise delegates to MiMa. Existing
sbt-typelevel baseline discovery remains active. A specific published version can
also be selected explicitly for all four modules:

```text
sbt -Dfs2.kafka.otel4s.compatibility.baseline=<published-version> \
  '+core/compatibilityCheck' '+trace/compatibilityCheck' \
  '+metrics/compatibilityCheck' '+telemetry/compatibilityCheck'
```

The selected version must actually publish all four artifacts for each supported
Scala version. Do not select an older trace-only release as the baseline for new
artifacts or invent an unpublished release to make the gate appear configured.
Use the first published 0.4 release as the initial baseline, then require this gate
for release validation. Coordinate artifact versions during this development
transition: the private cross-artifact observer protocol has intentionally changed.

Before promising a compatible release line, also run a downstream consumer compiled
against the chosen previous artifacts without recompiling it against the candidate.
Exercise that consumer with candidate core plus previous signal artifacts, and the
other supported module combinations. Scala access restrictions on internal protocols
do not eliminate their JVM linkage requirements. These runtime tests must cover
tracing, metrics, shared context, and deferred completion, alongside telemetry
expectations and MiMa. They cannot be replaced by compiling the consumer against the
candidate and running it against the same candidate.

Repository moves should preserve existing fully qualified public names. Changing
artifact coordinates requires a deliberate relocation strategy; ensure the old and
new artifacts do not accidentally contribute duplicate class definitions. New
capability bounds and public case-class shapes need review before release, even when
an erased method descriptor happens to remain unchanged.

The physical send/poll integration remains an upstream prerequisite. The hooks must
capture timestamps at the actual boundary, claim terminal completion once, preserve
application-owned context storage, and distinguish delivery provenance from
processing retries. Do not freeze those hook signatures as a public extension SPI
before they are exercised inside fs2-kafka. A Java-agent coexistence test and a
large-batch allocation benchmark remain release prerequisites for that integration.
