# Day 1 to Day 26

[README](../README.md) · [Architecture](architecture.md) · [HTTP examples](api.md) · [Day 26 review](day26.md)

Each link opens the code for that day. The early programs are independent, so an older version can run without overwriting the current broker's logs. Start in the repository root and run one server at a time.

## Days 1–9 · Go and HTTP

| Day | Original files | What to try |
| --- | --- | --- |
| 01 | [Calculator](../days/day01/day1-calculator.go) | Compare the two calls to `div`. Only one returns an error. |
| 02 | [Word counter](../days/day02/wc.go) · [Sample input](../days/day02/sample.txt) | Count how many times “the” occurs after converting the words to lowercase. |
| 03 | [Counter server](../days/day03/day3.server.go) | POST an amount to `/increment` and read `/count`. |
| 04 | [JSON API](../days/day04/day4-json-api.go) | Create a user and fetch it by ID. Restart and see what happens to the map. |
| 05 | [File persistence](../days/day05/day5-persistence.go) | Repeat Day 4 and inspect `users.json` after the first write. |
| 06 | [File storage](../days/day06/day6-persistence.go) · [Tests](../days/day06/day6-persistence_test.go) | Run `go test -v ./days/day06`. The tests save and reload users in temporary folders. |
| 07 | [Select and timeouts](../days/day07/select/main1.go) · [Jobs and results](../days/day07/workers/main2.go) · [Mutex](../days/day07/mutex/mutex.go) | Run the three programs separately. The counter example starts 1,000 goroutines. |
| 08 | [First rate limiter](../days/day08/day8-ratelimiter.go) | Watch how the handler drops timestamps outside the last minute. |
| 09 | [Configurable rate limiter](../days/day09/day8-ratelimiter.go) | Compare `/api?user=a` and `/login?user=a`. They have separate limits. |

The Day 9 refactor reused the Day 8 filename. The folders preserve both revisions, `7096b98` and `edcc7f6`, from the original learning repository. Days 3–6 listen on port 8090. Days 8–21 use port 8080.

```sh
(cd days/day02 && go run .)
(cd days/day07/mutex && go run .)
```

## Days 10–20 · Building the broker

| Day | Original program | What changed |
| --- | --- | --- |
| 10 | [FIFO queue](../days/day10/day10-queue.go) | POST to `/publish`. Each GET to `/consume` removes the oldest item from memory. |
| 11 | [Persistent queue](../days/day11/day11-persistent-queue.go) | Enqueue appends JSON to `queue.log`. A restart replays the file, including entries removed only from memory. |
| 12 | [Consumer groups](../days/day12/day12-queue.go) | Each group reads the same history using its own position. Restarting resets those positions. |
| 13 | [Work queue](../days/day13/day13-workqueue.go) | `/consume-work` takes a job and rewrites the log immediately. A worker can now fail after the job has disappeared. |
| 14 | [Two queues](../days/day14/day14-unified.go) | Orders and notifications get separate logs. `Consume` chooses a path using `isWorkQueue`. |
| 15 | [Direct fan-out](../days/day15/day15-fanout.go) | One request writes to both queues. What happens if only the first write succeeds? |
| 16 | [Outbox](../days/day16/day16-outbox.go) | `/event/publish` saves the event first. A poller delivers it later. The earlier path remains at `/event/publish1`. |
| 17 | [Cleanup](../days/day17/day17-cleanup.go) | A second ticker removes old processed events from the outbox. |
| 18 | [Persistent offsets](../days/day18/day18-offsets.go) | Subscriber positions survive a restart. Inspect them at `/notify/offsets`. |
| 19 | [Retry and backoff](../days/day19/day19-backoff.go) | Failed events wait 1, 2, 4 and 8 seconds between attempts. Other events can move ahead. |
| 20 | [Dead-letter queue](../days/day20/day20-dlq.go) | A fifth failure marks the event failed. The poller moves it to `dlq.log` for manual retry or discard. |

### Compare Day 10 and Day 11

Start the Day 10 server in one terminal.

```sh
(cd days/day10 && go run .)
```

From a second terminal, publish one message and leave it waiting.

```sh
base=http://127.0.0.1:8080
curl -sS -H 'Content-Type: application/json' -d '{"payload":"pack books"}' "$base/publish"
curl -sS "$base/size"
```

Stop the server with Ctrl+C, restart the same day and check `curl -sS "$base/size"` again. Day 10 starts empty. Repeat with `(cd days/day11 && go run .)`. Day 11 reloads the message from `queue.log`. Use a fresh folder for a repeatable first run.

## Days 21–26 · Acknowledgements and testing

These files share the root package. Run the commands from the repository root.

| Day | Files | Question |
| --- | --- | --- |
| 21 | [Broker](../day21-ack.go) · [ACK tests](../day21-ack_test.go) | Can another worker recover a job that never received an ACK? |
| 22 | [Benchmarks](../day22_bench_test.go) · [Measurements](benchmarks.md) | How much extra work does ACK do at a depth of 1,000? |
| 23 | [Concurrency tests](../day23_race_test.go) | What happens when 20 workers ask for a single job? |
| 24 | [Integration tests](../day24_integration_test.go) | If only the order write fails, does retry create a second notification? |
| 25 | [Restart tests](../day25_crash_test.go) | Which orders return when the files reopen? |
| 26 | [Project review](day26.md) · [Architecture](architecture.md) · [Open bugs](bugs.md) | Which behaviors did the tests verify, and what remains to investigate? |

```sh
go test -v -run '^TestAckSaveFailureAllowsRetry$' .
go test -race -v -run '^TestConcurrentConsume$' .
go test -v -run '^TestIntegrationPartialFailureRetry$' .
go test -v -run '^TestRestartRecoversOnlyUnfinishedOrders$' .
```
