# Go Message Broker

A single-process HTTP broker for exploring what happens when workers stop, disk writes fail, or the server restarts. It uses the Go standard library and local files.

| If you want to… | Publish to | How delivery works |
| --- | --- | --- |
| Assign a job to one worker at a time | `/order/publish` | The worker acknowledges the job after processing. Unfinished jobs can return. |
| Let several groups read the same stream | `/notify/publish` | Each group advances its own saved offset. |
| Send one event to both destinations | `/event/publish` | A background poller retries delivery from a persistent outbox. |

## Run locally

Use Go 1.23 or later on Linux or macOS. Start one process per working directory. The broker stores its logs in `./data/` and listens on `127.0.0.1:8080`.

```sh
git clone https://github.com/prathignas/go-message-broker.git
cd go-message-broker
go run .
```

In a second terminal, publish a job and claim it. This example uses `curl` and `jq` with an initially empty queue. Run the block together so the ACK arrives within the 10-second lease.

```sh
base=http://127.0.0.1:8080
curl -fsS -H 'Content-Type: application/json' \
  -d '{"payload":"pack order 42"}' "$base/order/publish"

job=$(curl -fsS "$base/order/work")
printf '%s\n' "$job"
id=$(printf '%s' "$job" | jq -er '.id')
receipt=$(printf '%s' "$job" | jq -er '.receipt')
curl -fsS -X POST "$base/order/ack?id=$id&receipt=$receipt"
curl -i "$base/order/work"
```

The last request returns **204 No Content**. In a real worker, finish the job before sending the ACK. Send a NACK to return unfinished work immediately.

To see recovery, publish another job, claim it, then stop the server before acknowledging it. Restart in the same directory and request `/order/work` again. The unfinished job returns with the same ID and a fresh receipt.

## Follow an event

```mermaid
flowchart TD
    P["POST /event/publish"] --> O[("Outbox")]
    O --> R["Delivery poller"]
    R -->|First| N[("Notifications")]
    R -->|Second| W[("Orders")]
    N --> G["Independent group offsets"]
    W --> C["Competing workers"]
    R -->|Five failed attempts| D[("Dead letters")]
    D -->|Manual retry| O
```

A successful event publish means the outbox accepted the event. A `processed` event has reached both queues. Workers may still be processing the order, and subscribers may still be behind. See the [delivery and recovery design](docs/architecture.md) for the failure cases between those steps.

## Check the implementation

```sh
go vet ./...
go test -race -count=1 ./...
go test -run '^$' -bench . -benchmem -benchtime=10x ./...
```

The [benchmark notes](docs/benchmarks.md) explain what each measurement includes. The [development history](docs/history.md) connects the tests to the bugs and design questions that motivated them.

## Scope

Use this broker for local experiments. It has no authentication or replication, and the data files contain plaintext payloads. A directory lock prevents a second broker from opening the same data directory. Queue state lives in memory as well as on disk. Notification history grows with every notification, and acknowledging one order rewrites the remaining work. Consumers must tolerate repeat deliveries.

See the [HTTP API](docs/api.md) for route details, independent subscriber examples, and dead-letter operations.
