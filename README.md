# Go message broker

I built this project to understand what happens between publishing a message and finishing the work. It runs in one Go process, uses the standard library and stores messages in local files.

Take one order for a box of books. **One worker** should pack it. **Both subscribers** should hear about it. The broker handles those two jobs differently.

```mermaid
flowchart TD
    A["POST /event/publish"] --> B["Outbox"]
    B --> C["Poller · every 100 ms"]
    C -->|First write| D["Notifications"]
    C -->|Second write| E["Orders"]
    D --> F["Email group"]
    D --> G["Analytics group"]
    E --> H["One available worker"]
    H -->|NACK| E
    H -->|ACK| I["Remove order from log"]
```

The poller marks the event `processed` once both queues accept it. **The worker can still be packing the books.** The ACK comes later.

[Architecture](docs/architecture.md) · [HTTP examples](docs/api.md) · [Days 10–25](docs/history.md) · [Benchmarks](docs/benchmarks.md) · [Bugs to investigate](docs/bugs.md)

## Try one order

Use Go 1.23 or later and a fresh checkout. The server listens on `:8080` and includes an unauthenticated test switch. Run it on a trusted local network and keep the port private.

```sh
git clone https://github.com/prathignas/go-message-broker.git
cd go-message-broker
go run .
```

In a second terminal, publish once. Wait for the server to print `delivered ... to both queues`.

```sh
base=http://127.0.0.1:8080
curl -sS -H 'Content-Type: application/json' \
  -d '{"payload":"pack the books"}' "$base/event/publish"
```

Now read as two groups and one worker.

```sh
curl -sS "$base/notify/subscribe?group=email"
curl -sS "$base/notify/subscribe?group=analytics"
curl -sS "$base/notify/offsets"
curl -sS "$base/order/work"
```

Look for the same message ID in all three deliveries. The offsets should read `{"analytics":1,"email":1}`. Copy the ID from the worker response into the next command.

```sh
id=REPLACE_WITH_THE_ID
curl -sS -X POST "$base/order/ack?id=$id"
curl -i "$base/order/work"
```

Expect `204 No Content`. For a second experiment, publish again, take the job and skip the ACK. Wait 11 seconds and request work again. The same ID comes back.

## Where to start reading

The earlier days each copied and extended the broker. This repo keeps one runnable version, [day21-ack.go](day21-ack.go), alongside the five files that exercise it. The [day-by-day notes](docs/history.md) link each step to its code.

| Question | Start here |
| --- | --- |
| Where do the queues get created? | [main](day21-ack.go#L903-L938) and [NewQueue](day21-ack.go#L487-L532) |
| What if only one queue accepts the event? | [processPending](day21-ack.go#L342-L360) and the [partial failure test](day24_integration_test.go#L31-L62) |
| Can two workers get the same waiting job? | [consumeWorkQueueInternal](day21-ack.go#L687-L707) and the [20-worker test](day23_race_test.go#L28-L78) |
| What does an ACK actually remove? | [Ack](day21-ack.go#L711-L732) and the [restart test](day25_crash_test.go#L36-L51) |

```sh
go test ./...
go test -race ./...
```

The tests use temporary directories. The running server keeps its logs in the directory where you started it. Restart there to pick up unfinished work.
