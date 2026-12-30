# HTTP API

[README](../README.md) · [Delivery and recovery](architecture.md)

Run `go run .` in the module root and set `base=http://127.0.0.1:8080` in a second shell.

## Publish

Send one UTF-8 JSON object with a string `payload`. The 1 MiB limit applies to the complete request body, including JSON encoding. A successful publish returns `201 Created` with an `id` and a `status`. Invalid bodies return `400` and oversized bodies return `413`.

| Method | Route | What has happened when the response arrives |
| --- | --- | --- |
| POST | `/order/publish` | The broker has persisted a job in the work queue. |
| POST | `/notify/publish` | The broker has appended a notification to the shared history. |
| POST | `/event/publish` | The outbox has accepted an event for asynchronous delivery to both queues. |

Direct publishes return the status `enqueued`. An event publish returns `queued in outbox`. Each publish gets a new ID. If a publisher times out and repeats its request, both requests may have succeeded. Include a stable business identifier in the payload when duplicates would matter.

## Work queue

| Method | Route | Result |
| --- | --- | --- |
| GET | `/order/work` | `200` with `id`, `payload`, and `receipt`, or `204` when no job is ready. |
| POST | `/order/ack?id=ID&receipt=RECEIPT` | Complete the current delivery and remove the order from the work log. |
| POST | `/order/nack?id=ID&receipt=RECEIPT` | Return the current job for immediate redelivery. |

A successful ACK or NACK returns `200` with the job ID and status `acked` or `nacked`. Use the receipt from your current claim. The lease lasts 10 seconds. A missing, expired, or stale receipt for an in-flight job returns `409`. A job that is no longer in flight returns `404`. A storage error during ACK returns `500`. Retry a failed save with the same receipt while the lease is valid. The [quick start](../README.md#run-locally) shows the full request sequence.

## Notifications

Each group starts at the beginning of the retained history. Readers sharing a group share its position. Omitting the group selects `default`. Malformed or repeated group parameters return `400` without advancing any group.

| Method | Route | Result |
| --- | --- | --- |
| GET | `/notify/subscribe?group=NAME` | Read the next message and advance this group. Returns `204` when caught up. |
| GET | `/notify/offsets` | Inspect the next message index for each group. |

On a fresh broker both groups below receive the same ID. The second read for `billing` returns `204` and the offsets end at 1 for each group.

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"payload":"order 42 placed"}' "$base/notify/publish"
curl -fsS "$base/notify/subscribe?group=billing"
curl -i "$base/notify/subscribe?group=billing"
curl -fsS "$base/notify/subscribe?group=shipping"
curl -fsS "$base/notify/offsets"
```

The broker saves the offset before returning the message. A failed save returns `500` and leaves the position unchanged. A lost response after a successful save can leave the subscriber without the message. Both `/notify/subscribe` and `/order/work` change state despite using GET. The [handlers](../http.go) send `Cache-Control: no-store` and reject HEAD on these routes. Avoid prefetching or blindly retrying either request.

## Outbox and dead letters

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"payload":"order 43 placed"}' "$base/event/publish"
curl -fsS "$base/outbox/all"
curl -fsS "$base/dlq"
```

| Method | Route | Result |
| --- | --- | --- |
| GET | `/outbox/pending` | Events awaiting delivery, including those waiting for a retry. |
| GET | `/outbox/all` | All retained outbox records, including recently processed events. |
| GET | `/dlq` | Count and list of dead letters. |
| POST | `/dlq/retry?id=ID` | Requeue a dead letter with the same ID and reset its retry state. |
| POST | `/dlq/discard?id=ID` | Remove a dead letter without retrying delivery. |

Successful operations return `200` with the ID and status `requeued` or `discarded`. An unknown ID returns `404`. A retry or discard can return `409` when a transfer between the outbox and dead-letter queue is incomplete. Check both stores again before repeating a request.

Look up the failed event's `last_error` and resolve the cause before retrying it. Discarding a dead letter cannot undo a successful write to one of the destinations.
