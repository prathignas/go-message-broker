# HTTP examples

[README](../README.md) · [Architecture](architecture.md) · [Source](../day21-ack.go#L837-L1138)

Start `go run .` in one terminal. In another, set `base=http://127.0.0.1:8080`. All publish examples use a JSON body such as `{"payload":"pack the books"}`. The server sets the ID.

## Pick a publishing route

| POST route | Destination | What a 201 response means |
| --- | --- | --- |
| `/event/publish` | Outbox, then both queues | The event is pending. The response includes its ID. |
| `/event/publish1` | Notifications, then orders, directly | Both writes succeeded. The response includes the ID. A partial failure has no automatic retry. |
| `/order/publish` | Orders only | The job is queued. Read its ID from `/order/work`. |
| `/notify/publish` | Notifications only | The event is queued. Read its ID when subscribing. |

## Return a job and take it again

Use an empty order queue. Copy the ID from the first response that contains one.

```sh
curl -sS -H 'Content-Type: application/json' \
  -d '{"payload":"pack the books"}' "$base/order/publish"
curl -sS "$base/order/work"
```

```sh
id=REPLACE_WITH_THE_ID
curl -sS -X POST "$base/order/nack?id=$id"
curl -sS "$base/order/work"
curl -sS -X POST "$base/order/ack?id=$id"
curl -i "$base/order/work"
```

The NACK puts the same job at the front. The next GET takes it again. The ACK finishes it. A final GET on an empty queue returns `204`.

| Request | Result |
| --- | --- |
| `GET /order/work` | `200` with `id` and `payload`, or `204` when nothing is ready |
| `POST /order/ack?id=…` | `200` on success, `404` for an ID outside `inFlight`, `500` if saving fails |
| `POST /order/nack?id=…` | `200` when returned to the queue, `404` for an ID outside `inFlight` |
| `GET /notify/subscribe?group=email` | Next event for this group, or `204` if caught up. An empty group name selects `default`. |
| `GET /notify/offsets` | Map from group names to the next positions they will read |

## Watch a partial delivery

Use a fresh local instance with no other clients. The debug switch affects the entire order queue. The block below turns writes back on after the first failure.

```sh
curl -sS "$base/debug/break?queue=order&on=true"
curl -sS -H 'Content-Type: application/json' \
  -d '{"payload":"send a replacement"}' "$base/event/publish"
sleep 1
curl -sS "$base/outbox/pending"
curl -sS "$base/debug/break?queue=order&on=false"
sleep 3
curl -sS "$base/outbox/all"
```

Look for `order: simulated failure` in the pending event. After the retry, look for `"status":"processed"` on that same ID. The notification queue should have just one copy. [The integration test](../day24_integration_test.go#L31-L62) checks this without waiting for the clock.

## Inspect or replay a failed event

To see the dead-letter queue (DLQ), leave order writes disabled for all five attempts in a local test. Allow a little over 15 seconds for the four backoff waits and poller ticks. **Turn writes back on before replaying.**

```sh
curl -sS "$base/debug/break?queue=order&on=false"
curl -sS "$base/dlq"
```

Copy a failed ID from `messages` and retry it.

```sh
id=REPLACE_WITH_THE_ID
curl -sS -X POST "$base/dlq/retry?id=$id"
curl -sS "$base/outbox/all"
```

| Request | What it does |
| --- | --- |
| `GET /outbox/pending` | Shows pending events, including ones waiting for a retry. An empty result can be `null`. |
| `GET /outbox/all` | Shows events still in the outbox, including recently processed ones. |
| `GET /dlq` | Returns `count` and `messages`. Inspect `last_error` and `attempts` here. |
| `POST /dlq/retry?id=…` | Requeues the same ID with zero attempts and removes its DLQ entry. |
| `POST /dlq/discard?id=…` | Deletes the DLQ entry without retrying. Both DLQ actions return `404` for an unknown ID. |
| `GET /debug/break?queue=order&on=true` | Simulates failed writes. The queue can be `order` or `notif`. Use `on=false` to restore writes. |
