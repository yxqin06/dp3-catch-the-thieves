# Build Guide: Pattern 1, Impossible Travel


## Components

### Reusable (All Patterns)

- **Consumer loop**: polls Kafka in batches and commits offsets per batch.
- **Filter**: logs `BOS`/`EOS` and keeps matching events. Only the match rule (here, in-person swipes) changes per pattern.
- **Dedup**: drops repeated `txn_id`s with `SET NX EX`.
- **Per-card history**: stores events in event-time order in a sorted set. Other patterns can key it by card or merchant.
- **Suppression**: allows one alert per entity within ±N simulated hours.
- **State bounds**: trims history by simulated time and sets real-time TTLs on every key.
- **Logging**: prints running counts every 10 seconds and one `SUSPECTED` line per detection.
- **Alert writer**: produces each alert to the `fraud-alerts` topic.
- **Alert sender**: reads `fraud-alerts` and POSTs to `/alert`.
- **Submitter**: at `EOS`, sends the last alerts, then POSTs `/submit`.

### Impossible Travel Only

- **Positions**: stores each swipe's lat/lon.
- **Neighbor lookup**: finds the swipes just before and just after the new one, so late swipes are handled.
- **Speed rule**: distance ÷ Δt; flags pairs over 900 km/h, or Δt = 0 with distance > 0.
- **Note parser (optional)**: uses an LLM to turn cardholder notes into a city and dates, so shared cards are excused.


These are instructions for a Claude Code session that builds the pattern 1 detector, the alert sender, and the final `/submit`, starting from a blank `consumer/main.py`.

## How To Use This Guide (For Claude)

- Follow `CLAUDE.md`: plan first, work one step at a time, and wait for the developer's approval before writing code.
- Each step has a **Decide** table. Before coding that step, ask the developer each question, show the options, and offer the **Default** as a suggestion. Use whatever they choose, even when it differs from the default, and adjust later steps to fit.
- At the end of each step, explain what changed and give the developer the **Verify** check to run. Do not start the next step until it passes.
- Start from the listed references and say which one you are using. Say so when you write something no reference covers.
- Never hard-code `card_id`s, seeds, or counts from practice rounds. Never print or log `WS_TOKEN` or `NVIDIA_API_KEY`.
- Record the decisions in a short `## Decisions Made` table at the bottom of this file as you go.

## Starting Point

- The stack already exists: `docker-compose.yml`, `producer/` (writes every message to topic `swipes`, key = `card_id`), Redpanda, Redis, and a `consumer` service that mounts `./logs`.
- The `consumer` service already receives `KAFKA_BROKER`, `REDIS_HOST`, `REDIS_PORT`, `GRADER_URL`, `WS_TOKEN` and `NVIDIA_API_KEY` (optional). Read them with `os.environ`.
- `consumer/requirements.txt` lists `quixstreams`, `redis` and `httpx`.
- `consumer/main.py` is empty.
- To reset between practice rounds, run `docker compose down -v && docker compose up`.


## References

- `ds3022/06_kafka/bluesky/bluesky-consumer.py`: quixstreams consumer poll loop with Redis.
- `ds3022/07_redis/basics.py`: keys and TTLs.
- `ds3022/07_redis/geosearch.py`: `GEOADD` and `GEODIST`.
- `ds3022/09_llm/nvidia-endpoint.py`: the NVIDIA request shape (it uses `openai`; here, use `httpx`, and read `NVIDIA_API_KEY`).
- `producer/main.py`: the `log()` helper, the 10-second reporter thread, topic creation with `TopicConfig`, and exiting the process when a thread crashes.
- README sections: "Stream / Endpoint Details" (message formats), "Rules that apply to every pattern", "1. Fraud Type: Impossible travel", "Cardholder notes and the LLM", "Sending alerts: `POST /alert`", "Final submission: `POST /submit`".

---

## Step 1: Skeleton And Logging

**Build:** constants and environment variables at the top, plus a `log()` helper that writes to stdout and to `logs/consumer-<timestamp>.log`.

| Question | Options | Default |
|---|---|---|
| Log file | one file per run vs. one fixed file | **one per run**, timestamped |

**Verify:** `docker compose up consumer` starts, and a log file appears in `logs/` with a startup line.

## Step 2: Poll Loop And Message Counts

**Build:** a quixstreams consumer on `swipes`. Poll in batches. Count messages by `type`, log `BOS` (save its `round_id`) and `EOS`. Add a reporter thread that logs running counts.

| Question | Options | Default |
|---|---|---|
| Consumer group | — | **`fraud-detectors`** |
| `auto_offset_reset` | `earliest` vs. `latest` | **`earliest`** (don't miss `BOS` if the consumer starts late) |
| Batching | one message per poll vs. batches | **batches of up to 500 messages or 0.5 real seconds** |
| Offset commits | per message vs. per batch | **per batch** |
| Log cadence | every N messages vs. every N real seconds | **every 10 real seconds**, the same as the producer |

**Verify:** run a practice round. The consumer's swipe count keeps pace with the producer's `produced` count, and `BOS`/`EOS` each appear once.

## Step 3: Filter And Dedup

**Build:** keep only `type == "swipe"` and `channel == "in_person"`. Drop duplicates with `SET seen:{txn_id} 1 NX EX <ttl>`.

| Question | Options | Default |
|---|---|---|
| Dedup TTL | Duplicates arrive within 5 *simulated* seconds, but Redis TTLs use *real* time | **10 real minutes** |

**Verify:** the `duplicates` metric is about 0.5% of swipes, and `redis-cli --scan --pattern 'seen:*' | head` shows keys with a TTL.

## Step 4: Per-Card History And Positions

**Build:** for each new swipe, add it to the card's history, ordered by `event_time` (ms), and store its position.

| Question | Options | Default |
|---|---|---|
| History structure | sorted set with member `txn_id\|lat\|lon` vs. sorted set of `txn_id` plus a GEO set | **`travel:{card_id}`** sorted set (score = event ms, member = `txn_id`) **plus `geo:{card_id}`** via `GEOADD` |
| History window | ~3 h (small, may miss very late swipes) vs. 12–24 h (more state) | **12 simulated hours**, trimmed with `ZREMRANGEBYSCORE` |
| Key TTL backstop | — | **30 real minutes** on `travel:` and `geo:` (a round is ~19 minutes) |
| Trim `geo:` by simulated time? | yes vs. TTL only | **TTL only**; about 67 swipes per card per day |

**Verify:** during a round, `ZRANGE travel:<some card> 0 -1 WITHSCORES` is in time order, and `GEOPOS geo:<card> <txn_id>` returns a position.

## Step 5: Neighbor Lookup And Speed Rule

**Build:** for each new swipe, find its stored neighbors just before and just after it by event time. A late swipe can land between two others, so check both pairs. Compute speed. Log `SUSPECTED impossible_travel card=... txn=... event_time=... kmh=...` for the later swipe of any pair over the limit.

| Question | Options | Default |
|---|---|---|
| Distance | haversine in Python (radius 6371 km, per README) vs. Redis `GEODIST` | **`GEODIST ... km`**. Redis uses a 6372.8 km radius, a 0.03% difference that only matters within ~0.3 km/h of 900 |
| Which pairs | previous swipe only vs. previous and next | **both** (late swipes) |
| Ties (same `event_time`) | — | order by `(event_time, member)`, the same as Redis, so a tied pair is reported once |
| Δt = 0 | — | alert if distance > 0 |

**Verify:** `SUSPECTED` lines appear with speeds over 900 km/h. Spot-check one pair by hand.

## Step 6: One Alert Per Incident

**Build:** suppress repeat alerts on the same card. Add a `suppressed` metric.

| Question | Options | Default |
|---|---|---|
| Rule | (a) one alert per card per round vs. (b) none within ±N simulated hours of an earlier alert | **(b) ±2 simulated hours**, using `alerts:{card_id}` sorted set + `ZCOUNT` |
| Why both sides? | — | swipes arrive late, so an earlier-in-time alert can arrive after a later one |

**Verify:** the share of cards with exactly two alerts 30–60 minutes apart drops sharply compared with Step 5 (see Pitfalls).

## Step 7: Throughput

**Build:** make sure the detector keeps up with ≥500 msg/s.

| Question | Options | Default |
|---|---|---|
| Redis calls | separate calls per swipe vs. pipelines per batch | **pipelines**: one round trip per stage per batch (dedup, store + neighbors, `GEODIST`, suppression check, record alert) |
| Bad data | crash vs. log and skip | **log and skip the batch**, so one malformed swipe or Redis error doesn't stop the consumer |

**Verify:** near the end of a round the consumer's counts stay close to the producer's, and `rpk group describe fraud-detectors` shows lag near 0.

## Step 8: Write Alerts To `fraud-alerts`

**Build:** produce each alert, in the README `/alert` format (`round_id`, `pattern`, `card_id`, `txn_ids`, `event_time`), to `fraud-alerts`. Flush once per batch. Count `alerts_written` in the 10-second log line, because Canvas questions need it.

| Question | Options | Default |
|---|---|---|
| Partitions | 1 vs. several | **1** (keeps the `EOS` marker in order behind every alert) |
| Key | `card_id` vs. none | **`card_id`** (`merchant_id` later for pattern 4) |
| Retention | — | **1 hour**, the same as `swipes` |

**Verify:** `rpk topic consume fraud-alerts -n 5` shows well-formed alerts with the round's `round_id`.

## Step 9: Alert Sender (`POST /alert`)

**Build:** a sender that consumes `fraud-alerts` and POSTs alerts to `GRADER_URL/alert` with `Authorization: Bearer $WS_TOKEN`. Use one `httpx.Client` and the README `post()` retry snippet. Log every reply.

| Question | Options | Default |
|---|---|---|
| Where it runs | own compose service vs. thread in the `consumer` container | **thread**, in its own module `consumer/alerts.py` with consumer group `alert-sender` |
| Batching | one POST per alert vs. buffer and POST an array | **buffer; POST at most every 10 real seconds**, one `round_id` per request. Alerts are on time within 2 simulated hours, about 25 real seconds near round end |
| Errors | — | **5xx / timeouts: retry up to 5 times with backoff. 4xx: log and drop. 429: stop sending for the round** |
| Thread crash | — | log the traceback and exit the process (`os._exit(1)`), as the producer does |

**Verify:** the log shows `POST /alert ... status=200 reply={"accepted": ...}`. Compare `stream_time` with the alert's `event_time` to see how quickly alerts go out.

## Step 10: `EOS` And `POST /submit`

**Build:** at `EOS`, the detector finishes its current batch, then writes an `EOS` marker (`round_id`, `events_received`, `total_events`) to `fraud-alerts`. When the sender reads it, it sends any buffered alerts, then POSTs `{"round_id", "events_received"}` to `/submit`. Save the request and reply to `logs/submit-<round_id>-<timestamp>.json`.

| Question | Options | Default |
|---|---|---|
| How the sender knows detectors are done | (a) `EOS` marker on `fraud-alerts` vs. (b) quiet period vs. (c) zero consumer lag | **(a)**: with 1 partition, the marker arrives after every alert |
| `events_received` | count in the consumer vs. use the producer's value in `EOS` | **producer's value** from `EOS` |
| 409 on a `/submit` retry | — | treat as success (the earlier attempt went through) |

**Verify:** the practice `/submit` reply shows `on_time: true`, `secs_after_eos` well under 60, `events_received == total_events`, and an `impossible_travel` score.

## Step 11 (Optional): Cardholder Notes And The LLM

**Build:** a note parser in `consumer/notes.py` that reads `cardholder_note` messages, calls the NVIDIA API for city, dates and approximate lat/lon, and stores the result. The detector then excuses a fast pair if either swipe is within 100 km of the note's city and its UTC date is within the note's dates. Excused suspects are not recorded as alerts, so they don't trigger suppression. Add `excused` and `held` metrics.

| Question | Options | Default |
|---|---|---|
| How notes reach the parser | own consumer group on `swipes` vs. in-memory queue from the detector | **own group `note-parser`**, the same shape as the sender |
| Suspect on a card whose note is still being parsed | alert anyway vs. hold | **hold up to 10 real seconds** (`note_pending:{card_id}` flag), then decide |
| City coordinates | model's lat/lon vs. lookup table | **model's lat/lon** |
| Storage | — | `notes:{card_id}` and the city added to `geo:{card_id}` as `note:{note_id}`, so `GEODIST` works |
| Model | see below | **`nvidia/nemotron-3.5-super-vl-120b-a12b`**, temperature 0, `max_tokens` 512, reasoning off (`"chat_template_kwargs": {"enable_thinking": false}`) |
| Prompt context | — | include the note's `event_time`, weekday and year, so "today" or "through Sunday" can be resolved |
| Bad replies | — | validate fields; retry once (wait 5 s on 429); otherwise skip and log. Space calls ≥1.5 s apart (limit 40/min) |
| Logging | main log only vs. separate file | **`logs/notes-<timestamp>.jsonl`** plus one `NOTE` line in the main log |
| No `NVIDIA_API_KEY` | — | log a warning and skip notes; everything else runs |

The README's suggested models (`meta/llama-3.3-70b-instruct` and others) now return HTTP 410. Check that the chosen model responds before class.

**Verify:** `logs/notes-*.jsonl` shows sensible cities and dates. `excused` is above 0, and pattern 1 precision in the practice `/submit` reply goes up.

---

## Pitfalls

- **The return trip also alerts.** A fraud swipe far from home also makes the cardholder's next swipe at home a fast pair. That second alert falls outside the case's time window and counts as a false positive. Suppression (Step 6) handles it.
- **Shared cards alternate cities all day.** Without notes, they alert again after every suppression window.
- **Late swipes can create new fast pairs** after an alert was sent. Alerts can't be withdrawn.
- **Real-time TTLs vs. simulated time.** Simulated time runs much faster and unevenly, so set TTLs from the real length of a round, not from simulated durations.
- **Starting after `BOS`** leaves `round_id` unset, and the grader rejects alerts with 400. Start the stack before the round.
- **Online swipes** use the merchant's registered address. Including them produces thousands of false alerts.

## Known Limits Of The Default Design

- A swipe arriving more than 12 simulated hours late may have no stored neighbors.
- A second, separate incident on the same card within 2 h of the first isn't reported.
- If the first alert on a card was wrong, a real incident within 2 h is suppressed.
- The sender stores offsets as it buffers, so a crash can lose buffered alerts (a crash also stops the process).
- Held suspects (Step 11) live in memory for up to 10 s.
- Model coordinates are approximate, so a suburb more than 100 km from the city center won't match a note.

## Decisions Made

| Step | Question | Choice |
|---|---|---|
| | | |

## Function Reference

### `consumer/main.py`

- **`log(msg)`** → `None`
  - Timestamp the line.
  - Print to stdout and append to `LOG_FILE` (under a lock).
- **`reporter()`** → never returns
  - Every `REPORT_EVERY` s, log all `stats` counts plus `held`.
- **`to_ms(event_time)`** → `int` epoch ms
  - Parse ISO string to milliseconds.
- **`to_iso(ms)`** → `str` ISO time
  - Format epoch ms as the stream's `...SSS Z` format.
- **`nearest(candidates, swipe, before)`** → `(ms, txn_id)` or `None`
  - Compare by `(event_time, txn_id)`.
  - Return the closest candidate before (or after) the swipe.
- **`drop_duplicates(r, swipes)`** → `list` of new swipes
  - Pipeline `SET seen:{txn_id} NX EX`.
  - Keep swipes where the set succeeded; count the rest as duplicates.
- **`store_and_find_pairs(r, swipes)`** → `list` of `(card_id, earlier, later)`
  - `ZADD` to `travel:`, trim to `HISTORY_MS`, `GEOADD` to `geo:`, set TTLs.
  - Fetch 3 neighbors on each side by score.
  - Pick previous and next with `nearest()`; return unique pairs.
- **`find_suspects(r, pairs)`** → `list` of suspect dicts
  - Pipeline `GEODIST` per pair.
  - Compute km/h; Δt = 0 with distance > 0 counts as infinite.
  - Keep pairs over `MAX_SPEED_KMH`; report the later swipe.
- **`check_notes(r, suspects)`** → `(ready, excused, held)`
  - Fetch `notes:` and `note_pending:` per card.
  - Hold suspects whose card has a pending note (up to `HOLD_SECS`).
  - `GEODIST` note city to both swipes; excuse if within `NOTE_RADIUS_KM` and dates match.
- **`log_excused(excused)`** → `None`
  - Count and log one `EXCUSED` line per suspect.
- **`decide(r, producer, suspects)`** → `None`
  - Merge with `held_suspects`, run `check_notes()`.
  - Save new held list, log excused, alert on the rest.
- **`write_alert(producer, alert, key)`** → `None`
  - Produce one JSON message to `fraud-alerts`.
- **`report_new_suspects(r, producer, suspects)`** → `None`
  - Sort by event time; `ZCOUNT alerts:` within ±`SUPPRESS_MS`.
  - Also suppress against alerts accepted earlier in this batch.
  - Record alert time, log `SUSPECTED`, write alert, flush producer.
- **`finish_round(r, producer, eos)`** → `None`
  - Wait until held suspects are decided.
  - Write the `EOS` marker to `fraud-alerts` and flush.
- **`process_batch(r, producer, messages)`** → `None`
  - Handle `BOS` (save `round_id`) and `EOS`; keep in-person swipes.
  - Dedup → store/pairs → suspects → `decide()`.
  - Release held suspects if no new swipes; call `finish_round()` last on `EOS`.
- **`run_thread(name, target)`** → `None`
  - Run a helper thread; on crash, log traceback and `os._exit(1)`.
- **`make_producer(app)`** → quixstreams producer
  - Define `fraud-alerts` (1 partition, 1 h retention); return producer.
- **`run()`** → never returns
  - Connect Redis, build app and producer, start reporter, sender and note threads.
  - Poll batches (`BATCH_SIZE` / `BATCH_WAIT`), skip bad JSON.
  - Process batch, log and skip on error, store offsets per batch.

### `consumer/alerts.py` (`AlertSender`)

- **`__init__(self, log)`** → `None`
  - Create one `httpx.Client` with the bearer token; init buffer and stats.
- **`post(self, path, body)`** → `httpx.Response` or `None`
  - POST JSON; retry on errors/5xx up to `POST_TRIES` with backoff.
- **`send_buffer(self)`** → `None`
  - Drop all if capped.
  - POST alerts for one `round_id`; log reply, update stats.
  - On 429, set `capped`.
- **`send_if_due(self)`** → `None`
  - Call `send_buffer()` if `POST_EVERY` s have passed.
- **`finish_round(self, eos)`** → `None`
  - Send remaining buffer, spacing POSTs; then `submit()`.
- **`submit(self, eos)`** → `None`
  - POST `round_id` and `events_received` to `/submit`.
  - Save request and reply to `logs/submit-<round_id>-<time>.json`.
- **`summary(self)`** → `str`
  - Format sender stats for the log.
- **`run(self)`** → never returns
  - Consume `fraud-alerts` (group `alert-sender`).
  - Buffer alerts; on `EOS` marker call `finish_round()`; send when due.

### `consumer/notes.py` (`NoteParser`)

- **`__init__(self, log)`** → `None`
  - Create Redis client and `httpx.Client` with the API key.
- **`ask_llm(self, note)`** → `str` reply text
  - Wait `MIN_CALL_GAP` since last call.
  - Build prompt with date context; POST to NVIDIA; raise on HTTP error.
- **`validate(reply_text)`** (static) → `dict`, or raises `ValueError`
  - Extract JSON; check `is_travel`, city, lat/lon, dates.
  - Return a normalized result.
- **`parse(self, note)`** → `(result, error)`
  - Call `ask_llm()` + `validate()`, retry once; wait 5 s on 429.
- **`store(self, note, result)`** → `None`
  - `RPUSH notes:{card}`; `GEOADD` city as `note:{note_id}`; set TTLs.
- **`handle(self, note)`** → `None`
  - Set `note_pending:`, parse, store if travel, clear pending.
  - Append to `notes-*.jsonl`; log one `NOTE` line.
- **`run(self)`** → `None` if no API key, else never returns
  - Consume `swipes` (group `note-parser`).
  - Byte-check for `cardholder_note`, decode, `handle()`; store offsets.
