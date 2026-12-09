# DP3: Catch the Thieves

A streaming pipeline that reads a day of simulated credit card swipes over a WebSocket, finds three kinds of fraud while the stream is running, and reports each case to a grader. The assignment text is in [assignment.md](assignment.md).

```
WebSocket -> producer -> Kafka "swipes" -> detector -> Kafka "fraud-alerts" -> alert sender -> grader
                                              |  ^
                                              v  |
                                             Redis        (note parser: LLM reads cardholder notes)
```

| Pattern | Rule |
|---|---|
| 1. Impossible travel | Two in-person swipes on one card, by event time, that imply a speed over 900 km/h. Skipped if a cardholder note explains the trip. |
| 2. Card testing | 5 or more swipes under $2.00 on one card within 10 minutes. |
| 3. Test then cash-out | 1 or 2 swipes under $2.00, then a swipe of $500 or more in `electronics` or `gift_card` within 15 minutes. |

## Requirements

- Docker with Compose. Limit Docker to **2 CPUs and 4 GiB** (Docker Desktop: Settings, Resources. WSL2: `processors=2` and `memory=4GB` in `.wslconfig`, then `wsl --shutdown`).
- `WS_TOKEN`, exported in your shell. The stack will not start without it.
- `NVIDIA_API_KEY`, exported in your shell. Optional: without it the note parser is switched off and pattern 1 alerts on shared cards.

```
export WS_TOKEN=<your-token>
export NVIDIA_API_KEY=<your-nvidia-key>
```

Both are read with `os.environ` and are never logged. There are no `.env` files.

## How to run

```
docker compose down -v     # clean start: deletes old Kafka and Redis data (logs/ is kept)
docker compose up          # builds and starts everything, no other steps
```

- Start the stack **before** a round begins (rounds start at :00, :20 and :40 UTC) and check that the producer log shows `HELLO ... "status":"waiting"`.
- **Do not restart once a round has started.** The stream cannot be replayed, so a restart misses `BOS` and the round cannot be scored.
- After `EOS` the alert sender sends the remaining alerts and then `POST /submit` by itself. The grader's reply is saved to `logs/submit-<round>-<time>.json`.
- For the graded run, set `WS_ENDPOINT` to `production` in `docker-compose.yml`. Before `docker compose down`, save the container output: `docker compose logs > logs/production-run.log`.

## Configuration

All settings are environment variables, set in the shell or in the `environment:` blocks of [docker-compose.yml](docker-compose.yml).

| Variable | Used by | Meaning |
|---|---|---|
| `WS_TOKEN` | producer, consumer | Token for the stream and the grader (from your shell) |
| `WS_HOST` | producer | WebSocket base URL, for example `ws://8zbjmo41-data.pods.uvarc.io` |
| `WS_ENDPOINT` | producer | `practice` or `production` |
| `GRADER_URL` | consumer | Grader base URL (`/alert`, `/submit`) |
| `NVIDIA_API_KEY` | consumer | Optional, for the note parser |
| `STUDENT_ID` | consumer | Optional, added to `/submit` (the grader identifies you by token) |
| `KAFKA_BROKER` | producer, consumer | `redpanda:9092` |
| `REDIS_HOST`, `REDIS_PORT` | consumer | `redis`, `6379` |

To point the stack at a different WebSocket or grader, change `WS_HOST` and `GRADER_URL` in `docker-compose.yml`.

## Components

| Part | File | What it does |
|---|---|---|
| Producer | [producer/main.py](producer/main.py) | Reads the WebSocket and writes every message to Kafka. Drops `HELLO`, adds `events_received` to `EOS`, reconnects at once if the stream is silent for 5 seconds. |
| Detector | [consumer/main.py](consumer/main.py) | Reads `swipes` in batches, removes duplicate `txn_id`s, runs patterns 1, 2 and 3 against Redis, and writes alerts to `fraud-alerts`. |
| Note parser | [consumer/notes.py](consumer/notes.py) | A thread. Asks an LLM (`nvidia/nemotron-3.5-super-vl-120b-a12b`, temperature 0) for the city and dates in each cardholder note. |
| Alert sender | [consumer/alerts.py](consumer/alerts.py) | A thread. Reads `fraud-alerts`, POSTs to `/alert` at most every 10 seconds, then POSTs `/submit` at `EOS`. |
| Infrastructure | [docker-compose.yml](docker-compose.yml) | Redpanda (1 broker, `--memory 1G`), Redpanda Console, Redis (`maxmemory 512mb`, `volatile-ttl`). |

The detector, note parser and alert sender run in one `consumer` container, each with its own Kafka consumer group (`fraud-detectors`, `note-parser`, `alert-sender`). Alerts go from the detector to the sender through the `fraud-alerts` topic, not through memory.

## Kafka topics

| Topic | Partitions | Key | Retention | Written by | Read by |
|---|---|---|---|---|---|
| `swipes` | 1 | `card_id` (`BOS` and `EOS` have none) | 1 hour | producer | detector, note parser |
| `fraud-alerts` | 1 | `card_id` (the `EOS` marker has none) | 1 hour | detector | alert sender |

## Redis keys

TTLs are real seconds. The `event_time` values (simulated time) are what the detectors compare.

| Key | Holds | TTL |
|---|---|---|
| `seen:{txn_id}` | Duplicate marker (`SET NX`) | 10 min |
| `travel:{card_id}` | Sorted set of in-person swipes, score = `event_time`. Also trimmed to 12 simulated hours. | 30 min |
| `geo:{card_id}` | GEO set of the same swipes, plus note cities, for `GEODIST` | 30 min |
| `alerts:{card_id}` | Pattern 1 alert times (one alert per card per 2 simulated hours) | 30 min |
| `notes:{card_id}` | Travel notes parsed by the LLM (city, dates) | 30 min |
| `note_pending:{card_id}` | Set while that card's note is being parsed | 60 s |
| `tiny:{card_id}` | Swipes under $2.00, score = `event_time` (patterns 2 and 3) | 30 min |
| `ct_alerts:{card_id}` | Pattern 2 alert times (one alert per 10 simulated minutes) | 30 min |
| `big:{card_id}` | Cash-out candidates, score = `event_time` (pattern 3) | 30 min |
| `co_alerted:{txn_id}` | Set once a cash-out has been alerted | 30 min |

## Design notes

**Event time, not arrival time.** Every rule uses the swipe's `event_time`. State is kept in Redis sorted sets ordered by `event_time`, so a swipe that arrives late is placed where it belongs in the card's history. Pattern 1 re-checks the neighbours on both sides of a late swipe. Pattern 2 looks 10 minutes before and after each tiny swipe, so a late swipe can complete a burst that is already stored. Pattern 3 is checked when the cash-out arrives and again when a late probe arrives. Nothing is dropped for being late.

**Duplicates and repeats.** About 0.5% of swipes are sent twice. The first time a `txn_id` is seen it is marked in Redis, and later copies are skipped (the copy always arrives within 5 simulated seconds, so a 10 minute real-time marker is plenty). Each incident gets one alert: patterns 1 and 2 suppress a second alert on the same card inside the incident window, and pattern 3 marks each cash-out once.

**Why the TTLs are what they are.** A round lasts about 19 real minutes, so 30 minutes keeps all state for the whole round, and then Redis lets it go. Dedup only has to outlive the 5 simulated seconds between a swipe and its copy. The pending-note flag is a 60 second backstop so a crash cannot hold a card forever.

**Notes and the LLM.** Notes are parsed in their own thread, one call per note, never per swipe. The prompt includes a calendar of the next 8 days so the model looks weekday names up instead of calculating them. If a fast pair of swipes is suspected while its card's note is still being parsed, the alert is held for up to 10 real seconds. A suspect is excused if either swipe of the pair is within 100 km of the note's city and its date falls inside the note's dates.

**End of round.** The producer adds `events_received` (data messages it got from the WebSocket) to `EOS` and exits once Kafka has everything. The detector finishes the batch that contains `EOS`, decides any held suspects, and writes an `EOS` marker to `fraud-alerts` after the last alert. Patterns 2 and 3 check each swipe on arrival, so they have nothing left to flush. With one partition the marker comes after every alert, so when the sender reads it, detection is finished. It sends what is left, then posts `/submit`.

**Dropped connections.** The stream cannot be replayed, so the producer reconnects immediately. It waits up to 120 seconds for silence before `BOS` and only 5 seconds during a round, because anything sent while a dead connection is still open is lost. Its `HELLO` status tells it which timeout applies. The old socket is closed before each reconnect, so the server never sees two connections for one token. `BOS` is sent once and never replayed, so if the producer rejoins a round without having seen it, it writes a stand-in `BOS` (marked `"synthetic": true`) built from the `round_id` in the `HELLO`. That lets the alerts carry a `round_id` and be accepted, but whatever was sent before the rejoin is lost, so `events_received` will be lower than `EOS.total_events`.

## Logs

Everything goes to `logs/` (mounted from the host, so it survives `docker compose down`). The running totals in the first two files are the metrics log: they are written every 10 seconds, whether or not a round is running.

| File | Contents |
|---|---|
| `producer-<endpoint>-<time>.log` | Messages received, produced and delivered, every 10 seconds |
| `consumer-<time>.log` | Running totals every 10 seconds (including `alerts_written`), one line per suspected case, grader replies |
| `notes-<time>.jsonl` | Every cardholder note and what the LLM returned |
| `submit-<round>-<time>.json` | The `/submit` request and the grader's reply |

## Layout

```
producer/        WebSocket -> Kafka (main.py, Dockerfile, requirements.txt)
consumer/        detector, note parser, alert sender (main.py, notes.py, alerts.py, ...)
docker-compose.yml
assignment.md    the assignment text
logs/            run logs
```

Built from the examples in the course repo [uvasds-systems/ds3022](https://github.com/uvasds-systems/ds3022): the WebSocket-to-Kafka producer and consumer loop (`06_kafka`), Redis keys, TTLs and GEO commands (`07_redis`), and the NVIDIA chat request (`09_llm`). The card-testing and cash-out detectors and the producer's reconnect logic are new code.
