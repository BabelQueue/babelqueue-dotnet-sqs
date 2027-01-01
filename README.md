# BabelQueue.Sqs

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

Amazon SQS transport for [BabelQueue](https://babelqueue.com) — "Polyglot Queues,
Simplified." Built on the AWS SDK for .NET and the framework-agnostic
[`BabelQueue.Core`](https://www.nuget.org/packages/BabelQueue.Core).

A canonical-envelope **publisher** and a URN-routed **consumer**, so an SQS-based .NET
service speaks the same wire contract (envelope shape, URN identity, trace propagation)
as the PHP/Laravel, Python, Go, Node and Java SDKs. Implements
[§3 of the broker-bindings contract](https://babelqueue.com).

## Install

```bash
dotnet add package BabelQueue.Sqs
```

It pulls `BabelQueue.Core` and `AWSSDK.SQS` transitively.

## Use

```csharp
using Amazon.SQS;
using BabelQueue.Sqs;

IAmazonSQS sqs = new AmazonSQSClient(); // your AWS config / credentials chain
var url = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders";

// produce
var id = await new SqsPublisher(sqs, url)
    .PublishAsync("urn:babel:orders:created", new Dictionary<string, object?> { ["order_id"] = 1042 });

// consume
var handlers = new Dictionary<string, BabelHandler>
{
    ["urn:babel:orders:created"] = async (env, message, ct) =>
    {
        // env.Data, env.TraceId, env.Attempts ...
    },
};
var consumer = new SqsConsumer(sqs, url, handlers, new SqsConsumerOptions
{
    OnError = (err, env, msg) => Console.Error.WriteLine(err),
});
await consumer.RunAsync(cancellationToken); // long-polls until cancelled
```

FIFO: `new SqsPublisher(sqs, url, fifo: true)` (the URL must end in `.fifo`). For
LocalStack/ElasticMQ, point the `AmazonSQSClient`'s `ServiceURL` there.

## Contract mapping (§3)

| Envelope | SQS |
| :--- | :--- |
| body | `MessageBody` (byte-identical across SDKs) |
| `job` (URN) | `MessageAttributes.bq-job` |
| `trace_id` | `MessageAttributes.bq-trace-id` |
| `meta.id` | `MessageAttributes.bq-message-id` |
| `meta.schema_version` | `MessageAttributes.bq-schema-version` (Number) |
| `meta.lang` | `MessageAttributes.bq-source-lang` |
| `meta.created_at` | `MessageAttributes.bq-created-at` (Number, ms) |
| `attempts` | reconciled to `ApproximateReceiveCount − 1` on receive |
| reserve / ack | visibility timeout → `DeleteMessage` |
| release / nack | `ChangeMessageVisibility(VisibilityTimeout = backoff)` |

## Retry, unknown URNs and dead-lettering

A throwing handler **releases** the message with
`ChangeMessageVisibility(VisibilityTimeout = RetryBackoffSeconds)` — it is never deleted, so
SQS redelivers it (at-least-once) and `ApproximateReceiveCount` stays the attempt counter.
`RetryBackoffSeconds` defaults to **`0` (redeliver immediately)**; it is clamped to 0–43200.

For a growing delay use the ADR-0034 §9 options (`RetryBackoffSeconds` is an alias of `RetryBackoff`):
`d(n) = min(RetryBackoffMax, RetryBackoff × RetryBackoffMultiplier^(n−1))` seconds, `n = ApproximateReceiveCount`
(`RetryBackoffMax = 0` means no cap of its own; the 43200 s SQS ceiling always applies), and
`RetryJitter = "full"` draws `uniform(0, d(n))`. Defaults (`0`, `1`, `0`, `"none"`) keep the constant behaviour.

> **Poison-loop risk.** With the default `0`, a message whose handler always fails is
> redelivered immediately, forever. Always give the source queue a native **redrive policy**
> so SQS moves it aside after N receives, and set a backoff if you want a pause between attempts:
>
> ```json
> { "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:…:orders-dlq\",\"maxReceiveCount\":\"5\"}" }
> ```

A message whose URN has no handler follows `UnknownUrnStrategy` (an `OnUnknownUrn` hook,
when set, takes precedence and the message is then deleted):

| Strategy | Effect |
| :--- | :--- |
| `fail` (default) | `OnError(UnknownUrnException)`; the message is left to SQS |
| `delete` | `DeleteMessage` |
| `release` | `ChangeMessageVisibility(UnknownUrnReleaseDelaySeconds)` — default `0`, same poison-loop caveat |
| `dead_letter` | send to `DeadLetterQueueUrl` with a `dead_letter` block (reason `unknown_urn`), then delete; no DLQ URL → nothing is written, the message is deleted and **one** `Trace` warning is written (a terminal drop, ADR-0044: `BabelQueue.Sqs: terminal drop, … reason=dead_letter_disabled meta_id=… trace_id=… queue=… attempts=…`) |

The DLQ is named `<queue>-dlq` (an SQS queue name cannot contain a dot). A FIFO DLQ (`<queue>-dlq.fifo`) is sent with `MessageGroupId = meta.queue` and
`MessageDeduplicationId = meta.id`. Any other strategy string is rejected by the constructor.

```csharp
var consumer = new SqsConsumer(sqs, url, handlers, new SqsConsumerOptions
{
    RetryBackoffSeconds = 30,
    UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
    DeadLetterQueueUrl = dlqUrl,
    OnError = (err, env, msg) => Console.Error.WriteLine(err),
});
```

The poll loop never stops on a bad message: a failing release, dead-letter send or delete on
the failure path is reported via `OnError` and the message is left to visibility expiry.
If the handler succeeds but the delete then fails, `OnError` receives a `BabelQueueException`
wrapping the broker error; the message is **not** released, so it reappears once its
visibility timeout expires and may be handled again (keep handlers idempotent).
**Schema-version gate and poison (ADR-0037).** Before decoding, the consumer reads the `bq-schema-version` message attribute. Absent or blank (empty / ASCII whitespace) decodes as usual; any other value must be exactly `"1"` (ordinal, no trimming). Otherwise the body is **not decoded**, `OnError` receives the rejection and the message is settled on its **first delivery** (whatever `ApproximateReceiveCount` says), never handed to a handler. A **poison body** (not a JSON object, no valid `job`/`urn`, any other non-conformant envelope) follows the same settle. Both read **only the configured `UnknownUrnStrategy`** (default `fail`; `release` behaves as `fail`) — an `OnUnknownUrn` hook affects an unknown URN only, never these:

| Configuration | Effect |
| :--- | :--- |
| `UnknownUrnStrategy = delete` | `DeleteMessage` (dropped) |
| `DeadLetterQueueUrl` set | write to the DLQ, then `DeleteMessage`: the **incoming body exactly as received** for a gated message (no `dead_letter` block); the **ADR-0035 record** (`reason: "poison"`) for a poison body. A failed write leaves the message undeleted (reported via `OnError`); visibility expiry redelivers it |
| no `DeadLetterQueueUrl` (also `dead_letter` strategy) | **native**: neither deleted nor released — visibility expiry redelivers it and the queue's `RedrivePolicy` moves it aside after `maxReceiveCount` (otherwise it is kept until retention ends). Configure a `RedrivePolicy` |

**Behaviour change:** with a `DeadLetterQueueUrl`, a poison or gated message is now dead-lettered at its first delivery instead of being redelivered toward the native mechanism, and under `delete` it is dropped. With no DLQ URL the behaviour is unchanged.

The envelope is unchanged (`schema_version` stays `1`); SQS is purely additive.

## OpenTelemetry `traceparent` propagation (ADR-0028)

For true cross-hop **span** parent-child linkage, the active producer span's W3C `traceparent`
rides as a String `MessageAttribute` **beside** the frozen envelope (never inside it). Produce with
the header-aware overload; the carrier is filled by `BabelQueue.Core`'s `Telemetry.PublishAsync`:

```csharp
using BabelQueue.Tracing;

var headers = new Dictionary<string, string>();
var publisher = new SqsPublisher(sqs, url);
await Telemetry.PublishAsync("urn:babel:orders:created", data, headers,
    env => publisher.PublishEnvelopeAsync(env, headers), "orders", Telemetry.Systems.AwsSqs);
```

`PublishEnvelopeAsync` sends the envelope `Telemetry.PublishAsync` built **as is** (no rebuild), so the producer
span's `messaging.message.id` is the `meta.id` on the wire. Pass the queue name as `Telemetry`'s `queue` argument:
it becomes `meta.queue`, which `PublishEnvelopeAsync` does not override.

On the consume side, surface the inbound attributes and start the consumer span as a child:

```csharp
["urn:babel:orders:created"] = Telemetry.Wrap(
    async env => { /* ... */ },
    SqsHeaders.Extract(message.MessageAttributes)) // call inside the handler with the raw Message
```

`SqsHeaders.Merge` never clobbers the contract `bq-*` attributes and respects the SQS 10-attribute
cap; with no `traceparent` the consumer falls back to the v0.1 `trace_id` mapping. A header-less
publish is byte-identical to `PublishAsync`. Requires `BabelQueue.Core 1.14.0`.

## Build & test

```bash
dotnet test
```

`IAmazonSQS` is an interface, so the unit tests mock it with Moq — no AWS, no network. The vendored conformance suite (v1.13.0: `poison_dlq`, `version_gate_sqs`) is run too.

## License

MIT
