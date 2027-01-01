# Changelog

All notable changes to `BabelQueue.Sqs` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.9.1] - 2026-12-29

Metadata only: no source, behaviour, dependency or wire change (`schema_version` stays 1).

### Changed

- Package description and tags, and the README opening, now use the canonical BabelQueue definition.

## [1.9.0] - 2026-12-19

### Changed

- `AWSSDK.SQS` dependency raised from 4.0.100.24 to 4.1.100, so the lowest `AWSSDK.SQS` an application resolves with this package is now 4.1.100. No source or wire change (`schema_version` stays 1).
- Vendored conformance suite updated to v1.13.0 (tests only; no source or wire change, `schema_version` stays 1). The conformance runner no longer reads the removed `expect.outcome_no_writer` (no 1.13.0 row carries it). CI pins `BQ_CONFORMANCE_VERSION` to 1.13.0; the `fetch.sh` sha256 (`BQ_FETCH_SH_SHA256`) is unchanged, the 1.13.0 script is byte-identical.

## [1.8.0] - 2026-12-08

### Fixed

- **A lone UTF-16 surrogate escape anywhere in a body is poison and no longer escapes `PollAsync` (ADR-0045).** A body with an unpaired surrogate escape (`"\ud800"`) in any string or member name, wherever it sits (`data`, `job`, `trace_id`, `meta`, an unknown or forbidden member such as `timestamp`, a `urn` alias next to a `job`, inside a nested array), is poison. Where `EnvelopeCodec.Decode` reads the string it threw an `InvalidOperationException` that `SqsConsumer` did not catch, ending `PollAsync` / `RunAsync` with the message unsettled. Where Decode does not read it (an unknown or forbidden member, a `urn` next to a `job`) the body was handed to the handler. The consumer now also asks the core `BodyVerdict` (which reads every string and member name) for a body Decode accepted. Like any non-conformant body: the handler is never called, `OnError` is told, and the body is settled by the ADR-0037 poison route: written unchanged in the ADR-0035 wrapper (`raw` is the body text, no `raw_encoding`, `dead_letter.reason: "poison"`) to the DLQ and deleted, or, with no `DeadLetterQueueUrl`, left to the queue's native redelivery (`RedrivePolicy`) as for every other poison body. A valid surrogate pair is still delivered. Nothing changes on the wire (`schema_version` stays `1`); no new `BabelQueue.Core` requirement (`BodyVerdict` ships in 1.14.0).

### Changed

- **Bodies the contract classifies as poison are now poison (behaviour change, hence a MINOR).** Besides the lone surrogate rule above, the consumer now applies the core `BodyVerdict` (the `identity_verdict` rules of ADR-0036 decision 4, locked by the conformance suite) to every body `EnvelopeCodec.Decode` accepts. A body that used to reach the handler but that the contract calls poison is now poison and takes the poison route: the handler is never called; with a `DeadLetterQueueUrl` the ADR-0035 record is written and the message deleted, with none it is left to the queue's native redelivery (`RedrivePolicy`) like every other poison body. Concretely: a known member of the wrong JSON type (`attempts` as a string or a non-integer number, `"1"` or `1.0`; `meta.created_at` as a string such as an ISO date; `meta.queue` as a number; `dead_letter` that is not an object or `dead_letter.failed_at` that is not an integer), a number in `data` that is not a finite double (`1e400`), and a repeated known member with a wrongly typed occurrence (`"trace_id":5` before `"trace_id":"t"`). A producer that writes these members loosely will find its messages in the dead-letter path after the upgrade instead of in the handler; fix the producer. The Kafka transport already behaved this way.

## [1.7.0] - 2026-12-05

### Changed

- **The `dead_letter` unknown-URN strategy with no DLQ is a logged terminal drop (ADR-0044).** With `UnknownUrnStrategy = dead_letter` and no `DeadLetterQueueUrl` the consumer deleted the message without a trace. It still never writes and still deletes, but now writes exactly one `System.Diagnostics.Trace` warning: `BabelQueue.Sqs: terminal drop, no dead-letter queue is configured: reason=dead_letter_disabled meta_id=... trace_id=... queue=orders attempts=2`. Not written when a `DeadLetterQueueUrl` is set, for `UnknownUrnStrategy = delete`, for an `OnUnknownUrn` hook, or for the paths SQS owns (visibility expiry and the queue's `RedrivePolicy` for an exhausted handler, a `fail` unknown URN, and a poison or version-gated body with no DLQ), which are not terminal drops and are unchanged. A failing trace listener never reaches the settle path.
- Envelope unchanged (`schema_version` stays `1`); no new `BabelQueue.Core` requirement; the vendored conformance pin is unchanged (there is no new case for this transport).


## [1.6.0] - 2026-11-11

### Added

- **`SqsPublisher.PublishEnvelopeAsync(envelope, headers, ...)`.** Sends an already-built `Envelope` exactly as given, with the §3 attribute projection and FIFO handling and the optional out-of-band `headers`, and returns `meta.id`. Use it as the `send` callback of `Telemetry.PublishAsync(..., headers, env => publisher.PublishEnvelopeAsync(env, headers), queue)`: the producer span's `messaging.message.id` was the `meta.id` of the envelope `Telemetry` built, while `PublishWithHeadersAsync(urn, data, ...)` rebuilt a different one, so the span id never matched the wire. Now it does. `PublishWithHeadersAsync` and `PublishAsync` delegate to it; their behaviour is unchanged. Envelope unchanged (`schema_version` stays `1`); no new `BabelQueue.Core` requirement.

## [1.5.0] - 2026-11-03

### Added

- **Dead-letter observer (ADR-0039 section 5.1).** New `SqsConsumerOptions.DeadLetterObserver` (`BabelQueue.IDeadLetterObserver`
  from `BabelQueue.Core`, e.g. `MetricsDeadLetterObserver`, which counts `babelqueue.dlq.messages`). It is called for each
  record the consumer **wrote** to `DeadLetterQueueUrl`, after the send is confirmed, at-least-once (if the `DeleteMessage` that
  follows fails the message is redelivered and written again, so the observer is called again; a FIFO DLQ deduplicates the
  record but not the call): an unknown URN under the `dead_letter`
  strategy (`reason` `unknown_urn`, `Queue` = `meta.queue`), a poison body (`poison`) and a raw schema-version-gated body
  (empty `reason`). `DeadLetterQueue` is the DLQ's name. It is not called when the send fails, when the message is dropped
  (`delete`), when no DLQ URL is set, or for exhausted retries, which stay with the queue's native `RedrivePolicy`. An exception
  the observer throws is caught and logged and never changes the settle outcome. `null` (the default) changes nothing.
  Needs a `BabelQueue.Core` release that ships `IDeadLetterObserver`; no wire change (`schema_version: 1`).

### Changed

- `BabelQueue.Core` dependency raised from `1.13.0` to `1.14.0` (`IDeadLetterObserver`).

## [1.4.0] - 2026-10-26

Implements ADR-0037 decisions 1 and 2. The envelope stays at `schema_version: 1`; every change is a consumer-side settle
decision. Ships as a **MINOR**.

### Changed

- **Behaviour change (with `SqsConsumerOptions.DeadLetterQueueUrl` set): a poison body is dead-lettered at its first delivery.**
  It is written to the DLQ as the ADR-0035 record (`reason: "poison"`, `dead_letter.original_queue` = the queue name; a strict
  JSON object is spliced byte for byte, anything else is wrapped as `raw`) via `BabelQueue.Core`'s `PoisonRecord`, then deleted
  after the write. Before, it was only reported and left to the native `RedrivePolicy`. A failed write leaves it undeleted
  (reported). A FIFO DLQ gets `MessageGroupId` = the queue name and `MessageDeduplicationId` = the SQS message id.
- **Behaviour change (with `DeadLetterQueueUrl` set): a `bq-schema-version`-gated message is written raw and deleted.** The
  incoming body is copied exactly as received (no `dead_letter` block, no ADR-0035 wrapping) to the DLQ, then deleted, on the
  first delivery.
- **`UnknownUrnStrategy = delete` now drops a poison or gated message** (`DeleteMessage`); before it was left to the native
  mechanism.
- **Only the configured `UnknownUrnStrategy` decides a poison or gated message** (default `fail`; `release` behaves as
  `fail`). The `OnUnknownUrn` hook, and its precedence over the strategy, apply to an unknown URN only — a hook-only consumer
  never drops a gated message silently. The unknown-URN path is unchanged.
- With no `DeadLetterQueueUrl` the behaviour is unchanged: the message is neither deleted nor released, so visibility expiry
  redelivers it and the queue's `RedrivePolicy` applies (the `dead_letter` strategy with no DLQ URL behaves the same).
- Vendored conformance suite updated to v1.8.0; CI pins v1.8.0. The runners cover the `poison_dlq` and `version_gate_sqs`
  sections.

### Docs

- The BabelQueue DLQ on SQS is `<queue>-dlq` (FIFO `<queue>-dlq.fifo`), not `<queue>.dlq`: an SQS queue name cannot contain a dot (ADR-0037 decision 7). README and XML docs only; `DeadLetterQueueUrl` is an explicit URL, so no code change.

## [1.3.0] - 2026-10-24

### Added
- ADR-0034 section 9 retry backoff on `SqsConsumerOptions`: `RetryBackoff` (seconds, default `0`),
  `RetryBackoffMultiplier` (default `1`), `RetryBackoffMax` (default `0` = no cap) and `RetryJitter`
  (`"none"` default, or `"full"` = `uniform(0, d(n))`), `d(n) = min(max, base * multiplier^(n-1))` with
  `n = ApproximateReceiveCount`. The SQS 12 h (43200 s) visibility ceiling still applies. Invalid values are
  rejected by the `SqsConsumer` constructor.

### Changed
- `RetryBackoffSeconds` is now an alias of `RetryBackoff`; the defaults keep the previous behaviour (constant
  delay, `0` = redeliver now, clamped to 0-43200). The formula is a local copy until `BabelQueue.Core`
  ships `RetryBackoffPolicy` and this package references it. Maintenance note: once the core is published with
  `RetryBackoffPolicy`, delete `src/BabelQueue.Sqs/RetryBackoff.cs` and use the core type, otherwise the two
  copies of the formula will drift apart.
- Conformance vendored at v1.6.0; CI verifies `fetch.sh` against a pinned sha256.

## [1.2.2] - 2026-10-10

### Fixed
- `SqsConsumer` now checks the `bq-schema-version` message attribute **before** decoding the body (§3.7). A value other than exactly `"1"` (ordinal, untrimmed) is rejected without decoding: `OnError` is invoked and the message is neither deleted nor released, so the queue's redrive policy takes over. Absent or blank (empty / ASCII whitespace) falls through to the normal decode. Mirrors the Pulsar gate; no public API change.

## [1.2.1] - 2026-10-03

### Changed
- Raise the `AWSSDK.SQS` floor from 4.0.3.3 to 4.0.100.15. No API or behaviour change.

## [1.2.0] - 2026-10-03

MINOR: new public options and a changed failure-path behaviour (see below); no existing
signature changed.

### Changed
- **Release uses the contract path (broker-bindings.md §3.5).** A throwing handler now always
  releases the message with `ChangeMessageVisibility(ReceiptHandle, VisibilityTimeout = backoff)`
  instead of silently waiting out the queue's visibility timeout; it is never deleted, so
  `ApproximateReceiveCount` stays the attempt counter. New `SqsConsumerOptions.RetryBackoffSeconds`
  (default `0` = redeliver now; clamped to 0–43200).
- **⚠ Poison-loop risk.** With the default `0`, a message whose handler always throws is
  redelivered immediately and indefinitely (previously it waited out the visibility timeout).
  **Configure a native redrive policy** on the source queue (`RedrivePolicy` with a
  `maxReceiveCount`, e.g. 5, targeting `<queue>.dlq`) so SQS moves it aside; set
  `RetryBackoffSeconds` for a delay between attempts.
- Require `BabelQueue.Core 1.8.0` — unknown envelope keys now survive every re-emit (dead-letter
  included) and forbidden keys are dropped with a warning.

### Added
- **Unknown-URN strategies.** New `SqsConsumerOptions.UnknownUrnStrategy` (`fail` default — unchanged
  behaviour — / `delete` / `release` / `dead_letter`), `UnknownUrnReleaseDelaySeconds` (default `0`,
  applied via `ChangeMessageVisibility`; the same poison-loop caveat applies) and `DeadLetterQueueUrl`
  (`dead_letter` sends the envelope with a `dead_letter` block to `<queue>.dlq`, then deletes;
  degrades to delete without a DLQ URL). A FIFO DLQ (`<queue>.dlq.fifo`) is sent with
  `MessageGroupId = meta.queue` and `MessageDeduplicationId = meta.id`. An `OnUnknownUrn` hook
  still takes precedence. An unrecognised strategy string is rejected by the `SqsConsumer`
  constructor (`ArgumentException`).

### Fixed
- **The poll loop survives failure-path broker errors.** A failing release, dead-letter send or
  unknown-URN delete (e.g. `ReceiptHandleIsInvalid` after the visibility window lapsed,
  throttling, a network fault) is reported via `OnError` and the message is left to visibility
  expiry; the rest of the batch keeps processing. On shutdown (cancelled token) a throwing
  handler's release is skipped.
- **A failing delete after a successful handler is no longer treated as a handler failure.** It
  is reported via `OnError` as a `BabelQueueException` wrapping the broker error and the message
  is **not** released (it returns on visibility expiry), so a throttled `DeleteMessage` no longer
  triggers an immediate redelivery of an already-processed message.
- `UnknownUrnStrategy` is snapshotted at construction; changing the options object afterwards
  no longer bypasses validation.

## [1.1.0] - 2026-06-21

### Added
- **OTel `traceparent` propagation (ADR-0028).** `SqsPublisher.PublishWithHeadersAsync(urn, data,
  headers, traceId)` carries an out-of-band header carrier (e.g. a W3C `traceparent` from
  `Telemetry.PublishAsync(…, headers, …)`) as **String** `MessageAttributes` **beside** the frozen
  envelope (GR-1) — merged by `SqsHeaders.Merge` so the contract `bq-*` projection always wins a key
  collision, blank keys/values are skipped, and the SQS 10-attribute cap is respected. The consume
  side surfaces inbound attributes via `public static SqsHeaders.Extract(message.MessageAttributes)`
  → `Dictionary<string,string>` to hand to `Telemetry.Wrap(handler, headers)`, so a consumer span
  becomes a true child of the producer span; with no `traceparent` it falls back to the v0.1
  `trace_id` mapping (no regression). A header-less publish is byte-identical to before.

### Changed
- Require `BabelQueue.Core 1.4.0` (the header-carrier seam version).

## [1.0.0] - 2026-06-12

### Added
- Initial release. An Amazon SQS transport on `BabelQueue.Core` + the AWS SDK for .NET v4
  (`AWSSDK.SQS`): `SqsPublisher` (canonical-envelope `SendMessage` with the §3
  `MessageAttributes` projection — `bq-job`/`bq-trace-id`/`bq-message-id`/
  `bq-schema-version`/`bq-source-lang`/`bq-created-at`; FIFO group/dedup) and
  `SqsConsumer` (long-poll receive → URN-routed `BabelHandler`s → `DeleteMessage`;
  SQS-native visibility-timeout retry; `attempts` reconciled to
  `ApproximateReceiveCount − 1`, never lowering a runtime-incremented count;
  `OnError`/`OnUnknownUrn` hooks). `net8.0`, Roslyn analyzers (latest-recommended,
  warnings-as-errors); 16 xUnit tests (incl. the cross-SDK SQS binding conformance) run
  with a Moq-mocked `IAmazonSQS` (no AWS, no network). The envelope is unchanged
  (`schema_version: 1`); SQS is purely additive.

[Unreleased]: https://github.com/BabelQueue/babelqueue-dotnet-sqs/compare/v1.2.1...HEAD
[1.2.1]: https://github.com/BabelQueue/babelqueue-dotnet-sqs/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/BabelQueue/babelqueue-dotnet-sqs/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/BabelQueue/babelqueue-dotnet-sqs/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/BabelQueue/babelqueue-dotnet-sqs/releases/tag/v1.0.0
