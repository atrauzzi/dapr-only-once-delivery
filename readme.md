# dapr-only-once-delivery

A .NET Aspire sandbox for exploring only-once-delivery with Dapr and bulk pub/sub semantics. It wires up a small pipeline of services that produce, batch, and consume messages through Dapr, backed by Kafka and Postgres running locally under Aspire.

![Pipeline diagram](./diagram.svg)

## What it does

The solution models a three-stage flow:

1. **Heartbeat** — publishes a `HeartbeatMessage` to the `heartbeat` topic every two seconds.
2. **Processor** — bulk-subscribes to `heartbeat`, folds a batch of events into a `BatchMessage` stamped with a deterministic SHA-256 hash of the (sorted) event IDs, and re-publishes to the `batches` topic. The bulk ack is only returned after the batch is successfully published.
3. **Consumer** — subscribes to `batches` and logs receipt. The deterministic hash on each `BatchMessage` is the intended dedupe key for downstream idempotency.

The deterministic hash is the interesting bit: because it's derived from the sorted set of event IDs, a redelivered batch will produce the same hash, letting the consumer recognize and drop duplicates and achieve only-once-delivery without needing bespoke state of its own.

## Projects

| Project | Role |
| --- | --- |
| `AppHost` | Aspire orchestrator. Boots Kafka, Postgres (with a `dapr_state` database), and each service with a Dapr sidecar. |
| `Heartbeat` | Background service that periodically publishes heartbeats. |
| `Processor` | Bulk-subscriber that batches heartbeats and republishes them as hashed `BatchMessage`s. |
| `Consumer` | Subscriber of the downstream `batches` topic. |
| `Contracts` | Shared message records (`HeartbeatMessage`, `BatchMessage`), topic/component names, and JSON options. |
| `ServiceDefaults` | Standard Aspire service defaults (telemetry, health checks, service discovery). |

## Dapr components

Defined under `AppHost/Resources/dapr/`:

- `pubsub` — `pubsub.kafka` against the Aspire-managed Kafka broker on `localhost:9092` (a Redis variant is commented out for reference).
- `state` — `state.postgresql` against the Aspire-managed Postgres instance, used as the transactional state store backing only-once-delivery.

## Running it

Requirements: .NET 10 SDK, Docker (for the Aspire-managed containers), and the Dapr CLI/runtime installed locally.

```bash
dotnet run --project AppHost
```

The Aspire dashboard will surface each service, its Dapr sidecar, and the Kafka/Postgres resources.
