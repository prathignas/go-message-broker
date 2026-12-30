# Bugs to investigate

[README](../README.md) · [Architecture](architecture.md) · [Existing tests](history.md)

These notes track the Day 21 behavior. Each item can become a small experiment, a failing test and a separate fix. The first case was reproduced in an earlier local run. The others describe paths to check.

| Case | What to try | What to look for |
| --- | --- | --- |
| 1. Large message on restart | In a temporary directory, write a 70 KiB payload followed by a small one. Reopen both stores. | [NewQueue](../day21-ack.go#L503-L523) reports a scanner error. [NewOutboxStore](../day21-ack.go#L471-L483) can return a partial or empty history without an error. |
| 2. Late ACK | Worker A takes an order. After 10 seconds, B takes the same ID. A sends its delayed ACK. | [Ack](../day21-ack.go#L711-L732) checks the ID alone. Can A remove the work B just received? |
| 3. Offset save failure | Block the temporary offset file and read one notification. Compare the next read before and after restart. | [The group offset advances](../day21-ack.go#L676-L684) before the save succeeds. The group may see a repeat after restart. |
| 4. Outbox save failure | Force a rewrite failure while marking an event processed. Compare the in-memory status with the reopened log. | [MarkProcessed](../day21-ack.go#L553-L571) changes memory first and prints save errors. A pending row can survive on disk. |
| 5. Timestamp IDs | Publish concurrently and count unique returned IDs as well as accepted requests. | [The ID comes from the clock](../day21-ack.go#L538-L543). A collision is possible. No collision has been demonstrated here. |
| 6. Two retries for one dead letter | Send two simultaneous retry requests for the same DLQ ID. Count matching outbox rows. | [Get, Requeue and Remove](../day21-ack.go#L1083-L1099) happen in separate calls. Check whether both requests can read the entry before either removes it. |

## First experiment

Start with case 1. Run it against temporary files so the normal logs stay usable. Compare the number of records written, the number recovered and the error returned by each constructor. Keep the small second message in the test. It shows whether one oversized row can hide the rest of the file.
