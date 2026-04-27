# dapr-only-once-delivery

A sandbox for exploring only-once-delivery with Dapr and bulk pub/sub semantics. It wires up a small pipeline of services that produce, batch, and consume messages through Dapr, backed by Kafka and Postgres.

![Pipeline diagram](./diagram.svg)

## Prerequisites

Install the runtime dependencies before running anything below:

- **.NET 10 SDK** — <https://dotnet.microsoft.com/download/dotnet/10.0>
- **Docker** (with Compose v2) — <https://docs.docker.com/engine/install/>
- **Dapr CLI** — <https://docs.dapr.io/getting-started/install-dapr-cli/>

Then initialize the Dapr runtime once on your machine:

```bash
dapr init
```

This pulls the Dapr placement, scheduler, and default Redis containers used by the sidecars.

## Background: By default, Dapr pub/sub is at-least-once

In a "regular" (non-bulk) Dapr subscription, the flow is:

1. Your app declares the topics it wants delivered, either programmatically (`.WithTopic(...)`) or declaratively in a `Subscription` resource.
2. The Dapr **sidecar** (not your app) holds the broker connection and consumes messages on your behalf — your code never talks to Kafka/Redis/etc. directly.
3. For each message, the sidecar POSTs a single [CloudEvent](https://github.com/cloudevents/spec) to the route your app exposes (e.g. `POST /batches`).
4. Your app returns a status — `SUCCESS`, `RETRY`, or `DROP` — and only after `SUCCESS` does the sidecar commit the broker offset / ack to the broker.
5. If the response is `RETRY`, the app crashes, the sidecar restarts, or the response never makes it back, the broker re-delivers the same message later.

That's the **at-least-once** guarantee: the sidecar will not lose a message, but it can — and under any kind of failure, *will* — deliver the same message more than once. Bulk subscribe (used by Processor here) is the same model with batched HTTP requests and per-entry acks. Exactly-once is **not** offered by the building block; application code is expected to be idempotent.

- [Pub/sub overview — message delivery guarantees](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-overview/#message-delivery)
- [Subscription methods and response statuses](https://docs.dapr.io/developing-applications/building-blocks/pubsub/subscription-methods/)
- [Publish and subscribe to bulk messages](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-bulk/)
- [State store API — used here as a dedupe table](https://docs.dapr.io/reference/api/state_api/)

This sandbox shows one way to claw back exactly-once *effects* on top of that contract: derive a deterministic key from the batch contents, and let a downstream consumer dedupe against a state store.

## What it does

The solution models a three-stage flow:

1. **Heartbeat** — publishes a `HeartbeatMessage` to the `heartbeat` topic every two seconds.
2. **Processor** — bulk-subscribes to `heartbeat`, folds a batch of events into a `BatchMessage` stamped with a deterministic SHA-256 hash of the (sorted) event IDs, and re-publishes to the `batches` topic. The bulk ack is only returned after the batch is successfully published.
3. **Consumer** — subscribes to `batches`, checks the hash against the Dapr state store, and skips on duplicates.

The deterministic hash is the interesting bit: because it's derived from the sorted set of event IDs, a redelivered batch will produce the same hash, letting the consumer recognize and drop duplicates and achieve only-once-delivery without needing bespoke state of its own.

## The interesting bits

**Processor** — bulk-subscribes, hashes the sorted event IDs, publishes downstream, and only then acks the batch ([`Processor/Program.cs`](./Processor/Program.cs)):

```csharp
app
    .MapPost("heartbeat", async (
        [FromServices] DaprClient daprClient,
        [FromServices] ILogger<HeartbeatMessage> logger,
        [FromBody] BulkSubscribeMessage<HeartbeatMessage> bulkMessage
    ) =>
    {
        // Prepare acknowledgements for each message in the batch.
        var responses = bulkMessage.Entries.Select((entry) => (
            entry.Event,
            Acknowledgement: new BulkSubscribeAppResponseEntry(entry.EntryId, BulkSubscribeAppResponseStatus.SUCCESS)
        )).ToList();

        // Deterministic hash from all Event.Id values — sorted so order can't change it.
        var sortedIds = responses.Select(r => r.Event.Id).OrderBy(id => id).ToList();
        var concatenatedIds = string.Join("|", sortedIds);
        var hashBytes = SHA256.HashData(Encoding.UTF8.GetBytes(concatenatedIds));
        var hash = Convert.ToHexString(hashBytes);

        var payload = new BatchMessage
        {
            // Downstream consumers will use this hash to dedupe.
            Hash = hash,
            Events = responses.Select((response) => response.Event).ToList(),
        };

        var serializedPayload = JsonSerializer.SerializeToUtf8Bytes(payload, JsonOptions.DefaultJsonOptions);
        await daprClient.PublishByteEventAsync(ResourceNames.PubSub, ResourceNames.BatchesTopic, serializedPayload);

        // Only ack the batch after a successful publish — if publish fails, redelivery
        // produces the same hash, and the consumer is responsible for idempotency.
        return new BulkSubscribeAppResponse(responses.Select((pair) => pair.Acknowledgement).ToList());
    })
    .WithTopic(ResourceNames.PubSub, ResourceNames.HeartbeatTopic)
    .WithBulkSubscribe(new()
    {
        MaxMessagesCount = 10,
        MaxAwaitDurationMs = 10000,
        TopicName = ResourceNames.HeartbeatTopic,
    });
```

**Consumer** — uses the hash as a dedupe key against the Dapr state store ([`Consumer/Program.cs`](./Consumer/Program.cs)):

```csharp
app
    .MapPost("batches", async (
        [FromServices] DaprClient daprClient,
        [FromServices] ILogger<BatchMessage> logger,
        [FromBody] BatchMessage batch
    ) =>
    {
        var dedupeKey = $"batch:{batch.Hash}";

        // Redelivery of the same set produces the same key, so a hit means we've already applied it.
        var seen = await daprClient.GetStateAsync<string?>(ResourceNames.StateStore, dedupeKey);
        if (seen is not null)
        {
            logger.LogInformation("Duplicate batch {Hash} ({Count} events) — skipping", batch.Hash, batch.Events.Count);
            return;
        }

        await daprClient.SaveStateAsync(ResourceNames.StateStore, dedupeKey, batch.Hash);
        logger.LogInformation("Applied batch {Hash} ({Count} events)", batch.Hash, batch.Events.Count);
    })
    .WithTopic(ResourceNames.PubSub, ResourceNames.BatchesTopic);
```

## Projects

| Project | Role |
| --- | --- |
| `Heartbeat` | Background service that periodically publishes heartbeats. |
| `Processor` | Bulk-subscriber that batches heartbeats and republishes them as hashed `BatchMessage`s. |
| `Consumer` | Subscriber of the downstream `batches` topic. |
| `Contracts` | Shared message records (`HeartbeatMessage`, `BatchMessage`), topic/component names, and JSON options. |
| `ServiceDefaults` | Telemetry, health checks, and service discovery defaults shared by every service. |
| `AppHost` | Optional .NET Aspire orchestrator (see [Alternative](#alternative-net-aspire)). |

## Dapr components

Defined under `AppHost/Resources/dapr/` and referenced by `dapr.yaml`:

- `pubsub` — `pubsub.kafka` against the Kafka broker on `localhost:9092` (a Redis variant is commented out for reference).
- `state` — `state.postgresql` against the local Postgres instance, used as the transactional state store backing only-once-delivery.

## Running it

Bring up Kafka and Postgres:

```bash
docker compose up -d
```

Run the three services with their Dapr sidecars:

```bash
dapr run -f dapr.yaml
```

`dapr.yaml` is a [Dapr Multi-App Run](https://docs.dapr.io/developing-applications/local-development/multi-app-dapr-run/) template that launches `heartbeat`, `processor`, and `consumer` with shared `logLevel: debug` and the components above. Per-app Dapr/app logs land under each project's `.dapr/logs/`.

Tear everything down with:

```bash
dapr stop -f dapr.yaml
docker compose down
```

### Alternative: .NET Aspire

The `AppHost` project orchestrates the same three services, sidecars, Kafka, and Postgres via Aspire and surfaces them in the Aspire dashboard:

```bash
dotnet run --project AppHost
```

This is kept around for parity and dashboard convenience; the Dapr-CLI flow above is the primary way to run the sandbox.
