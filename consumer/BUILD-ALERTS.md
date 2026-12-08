# Build Notes: Alert Sender

## Scope

- `consumer/main.py` (detector): records `round_id` from `BOS`, writes each pattern 1 alert to `fraud-alerts`, and at `EOS` writes an `EOS` marker to `fraud-alerts` after the last alert.
- `consumer/alerts.py` (new): the `AlertSender` class consumes `fraud-alerts` and POSTs to the grader's `/alert`.
- `consumer/requirements.txt`: adds `httpx`.
- Not in scope yet: `POST /submit`. There is a TODO for it in `AlertSender.finish_round()`.

## References

- README "Submission": the `post()` retry snippet, which uses one `httpx.Client` for the whole run.
- `producer/main.py`: topic definition with `TopicConfig`, and the crash-exits-the-process pattern for threads.

## Flow

1. The detector finds a suspect and checks `SET alerted:{txn_id} NX`. If the key is new, it produces an alert to `fraud-alerts` (key = `card_id`) and calls `flush()` once per batch.
2. `AlertSender` (consumer group `alert-sender`) reads `fraud-alerts` and adds each alert to a buffer.
3. When at least 10 real seconds have passed since the last POST, it sends the whole buffer to `POST /alert` as one JSON array. The array holds alerts for one `round_id` only, because the grader rejects mixed rounds.
4. It logs every reply (status and body), for example `POST /alert alerts=12 status=200 reply={"accepted": 12, ...}`.
5. At `EOS`, the detector first finishes the swipes in the current batch, then writes `{"type": "EOS", "round_id", "events_received", "total_events"}` to `fraud-alerts`. With one partition, that marker comes after every alert.
6. When the sender reads the marker, it sends whatever is still in the buffer, still waiting out the 10-second spacing, and logs a summary. `/submit` goes there next.

## Design Questions And Decisions

| # | Question | Options | Decision |
|---|---|---|---|
| 1 | Where the sender runs | (a) separate `alerts.py` with its own compose service vs. (b) a thread inside the `consumer` container | **(b) thread**, kept in its own module `alerts.py` with its own Kafka consumer group |
| 2 | `fraud-alerts` topic | — | **1 partition, key = `card_id` (`merchant_id` later for pattern 4), 1-hour retention** |
| 3 | Error replies | — | **4xx: log and drop, no retry. 429: log a warning and stop sending for the rest of the round** |
| 4 | `EOS` handling | — | **Detectors finish any final alerts, then the EOS marker tells the sender to send the rest. `/submit` follows (next step)** |
| 5 | Build notes | — | **This file** |

## Other Choices Made In The Code

- POSTs happen at most once every 10 real seconds, as you requested. Alerts count as on time within 2 simulated hours, which near the end of a round is about 25 real seconds, so 10 seconds leaves margin.
- Timeouts, connection errors and 5xx replies are retried up to 5 times with a growing delay. If all 5 fail, that batch is logged as dropped.
- If the sender thread crashes, it logs the traceback and exits the whole process (`os._exit(1)`), the same as the producer's writer thread, so the failure is visible.
- `WS_TOKEN` is read from the environment and never logged.

## Known Limits

- If the consumer starts after a round's `BOS`, `round_id` is `None` and the grader rejects the alerts with 400.
- At `EOS` the sender may wait up to 10 seconds for its last POST. That leaves about 50 seconds of the 60-second window for `/submit`.
- The sender stores Kafka offsets as it buffers, not after a successful POST. A crash can lose buffered alerts, but a crash also stops the whole process.

## Revision 2: `/submit`

- After the remaining alerts are sent at `EOS`, `AlertSender.submit()` POSTs `{"round_id", "events_received"}` to `/submit`. It uses the same retrying `post()` as alerts, and there is no 10-second wait before it.
- `student_id` is added only if the `STUDENT_ID` environment variable is set. The grader identifies you by token, and the README lists only a missing `round_id` as a 400 error.
- The request, the HTTP status and the reply are saved to their own file, `logs/submit-<round_id>-<YYYYMMDD-HHMMSS>.json`, and a short line goes into the consumer log as well.
- Production accepts only one `/submit`. If a retry gets 409, the earlier attempt went through, and the 409 is saved as the reply.
- Timing: the last alert POST can take up to 10 s after `EOS`, then `/submit` goes out right away, well inside the 60-second window.
