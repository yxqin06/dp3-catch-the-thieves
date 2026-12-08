# DP3: Catch the Thieves :credit_card:

A server streams a full day of credit card swipes from a fictional city, sped up to about 19 minutes. Hidden in that stream are four kinds of fraud: two you must catch, and two more you can try for extra credit. Your job is to build a pipeline that catches them while the stream is running and reports each one to a grader.

The fraud rules themselves are simple. The hard part is the data: it comes in fast (up to about 480 messages a second), some of it arrives late and out of order, some of it is sent twice, and you can't rewind the stream if you miss something.

## Contents

- [DP3: Catch the Thieves :credit\_card:](#dp3-catch-the-thieves-credit_card)
  - [Contents](#contents)
  - [Architecture](#architecture)
  - [Steps](#steps)
  - [Things to know up front](#things-to-know-up-front)
  - [The stream](#the-stream)
    - [Working alone or in pairs](#working-alone-or-in-pairs)
    - [Authentication](#authentication)
    - [Stream / Endpoint Details](#stream--endpoint-details)
      - [Message formats](#message-formats)
  - [What to build](#what-to-build)
    - [Reference code](#reference-code)
  - [Keeping up with the stream](#keeping-up-with-the-stream)
- [Detecting fraud patterns 1–4](#detecting-fraud-patterns-14)
  - [Summary of detection rules](#summary-of-detection-rules)
  - [Rules that apply to every pattern](#rules-that-apply-to-every-pattern)
  - [1. Fraud Type: Impossible travel](#1-fraud-type-impossible-travel)
    - [Cardholder notes and the LLM](#cardholder-notes-and-the-llm)
  - [2. Fraud Type: Card testing](#2-fraud-type-card-testing)
  - [3. Fraud Type: Test then cash-out](#3-fraud-type-test-then-cash-out)
  - [4. Fraud Type: Merchant burst](#4-fraud-type-merchant-burst)
- [Deliverables](#deliverables)
    - [1. Graded-run submission](#1-graded-run-submission)
    - [2. Canvas questions](#2-canvas-questions)
    - [3. Code repository](#3-code-repository)
    - [Grading](#grading)
- [Submission](#submission)
    - [Sending alerts: `POST /alert`](#sending-alerts-post-alert)
    - [Final submission: `POST /submit`](#final-submission-post-submit)
    - [Checking your progress: `GET /status`](#checking-your-progress-get-status)
    - [How you are scored](#how-you-are-scored)

## Architecture

```mermaid
flowchart LR
    A[WebSocket stream] --> B[Producer]
    B --> C[(Kafka: swipes)]
    C --> D[Detectors]
    D <--> R[(Redis)]
    D --> E[(Kafka: fraud-alerts)]
    E --> F[Alert sender]
    F --> G[Grader]
```

Everything runs in Docker and starts with `docker compose up`. Details are in [What to build](#what-to-build).

## Steps

1. **Copy this repo** to your own GitHub account. It is a template, so the button below makes a fresh copy for you.

   [![](https://img.shields.io/badge/Copy%20this%20Repo-%E2%86%92-1f883d?style=for-the-badge&logo=github&labelColor=197935)](https://github.com/new?template_name=dp3-catch-the-thieves&template_owner=uvasds-systems&visibility=private&name=dp3-catch-the-thieves)

2. **Decide whether to work alone or with a partner, then get your token** (and an NVIDIA API key if you use the optional LLM). See [Working alone or in pairs](#working-alone-or-in-pairs) and [Authentication](#authentication).
3. **Build the stack:** one or more detectors and an alert sender. A working producer is provided in `producer/`, and you may modify it. See [What to build](#what-to-build). Before you start, stop any other course stacks you have running (for example, run `docker compose down` in your `06_kafka` folder) to free up CPU and memory. `docker compose up` rebuilds your producer and consumer images each time, so code changes are always picked up.
4. **Write the detectors.** Patterns 1 and 2 are required. Patterns 3 and 4 are optional extra credit: one of them can earn 1 point toward your course grade. See [Detecting fraud patterns 1–4](#detecting-fraud-patterns-14).
5. **Practice.** Run your stack against the practice stream as many times as you like. Each practice round tells you how you scored, and `GET /status` shows your score so far during the round. See [Submission](#submission).
6. **Do your one graded run** against the production stream (change `WS_ENDPOINT` from `practice` to `production` in `docker-compose.yml`), no later than the round that starts at **11:40 pm Eastern on Wednesday, December 9**. You only get one.
7. **Answer the Canvas questions and turn in your code.** See [Deliverables](#deliverables).

## Things to know up front

- A new round starts at **:00, :20 and :40** past every hour. Each round opens with a `BOS` message and ends with an `EOS` message.
- The stream starts slow and speeds up over the 19 minutes, from about 40 messages a second at the start to about 480 at the end. Roughly half of all messages come in the last 5 minutes, so test that your pipeline can handle at least 500 a second.

  ![Message rate during a round](images/message-rate.png)

- Each swipe has an `event_time`. Use it as your clock, not the time on your computer.
- Send each alert as soon as you find it. After `EOS`, you have **60 seconds** to send your final submission.
- Your whole stack must run within **2 CPUs and 4 GiB of memory**.

---

## The stream

### Working alone or in pairs

You may work alone or with one partner. A pair shares one repository, one stack and one token: pick one partner's token and use it for your production run. Using both partners' tokens on `/production` is not allowed. Each partner answers the Canvas questions separately.

### Authentication

An authentication token has been generated for each student. Visit `http://8zbjmo41-data.pods.uvarc.io/token/<your-computing-id>` to retrieve yours.

If you use the optional LLM for pattern 1, you also need a free NVIDIA API key (see [Cardholder notes and the LLM](#cardholder-notes-and-the-llm)).

Save them as environment variables on your laptop so you never have to paste them into code. Add these lines to your shell profile (`~/.zshrc` on a Mac, `~/.bashrc` on Linux or Git Bash), then open a new terminal:

```
export WS_TOKEN=<your-token>
export NVIDIA_API_KEY=<your-nvidia-key>
```

On Windows (PowerShell), run this once, then open a new terminal:

```
setx WS_TOKEN <your-token>
setx NVIDIA_API_KEY <your-nvidia-key>
```

`docker compose` reads them from your shell and passes them into your containers. If `WS_TOKEN` isn't set, `docker compose up` stops with an error telling you so. Skip `NVIDIA_API_KEY` if you don't use the LLM.

### Stream / Endpoint Details

| Endpoint | URL | How Often |
|---|---|---|
| Practice | `ws://8zbjmo41-data.pods.uvarc.io/practice?token=<your-token>` | as often as you like |
| Production | `ws://8zbjmo41-data.pods.uvarc.io/production?token=<your-token>` | once, for your grade |

**How a round works**

- Rounds start at **:00, :20 and :40** past every hour (UTC) and last about 19 minutes. Each one is a simulated day: 200,000 swipes from about 3,000 cards, plus about 90 cardholder notes.
- When you connect before the next run starts, you get a `HELLO` message saying which round you'll receive and how many seconds until it starts. `HELLO` is not data: don't write it to Kafka. After that, nothing arrives until the round's `BOS` message.
- If you connect while a round is already running, you wait for the next one.
- The round ends with `EOS`, which gives the exact number of data messages sent. Every late event arrives before `EOS`.
- Nothing is replayed. If you aren't connected, or your producer drops messages, that data is gone. Record everything from `BOS` to `EOS`.

**Practice vs. production**

Both use the same message formats and schedule. Every practice round has the same number of fraud cases, decoys, late events and notes. Production rounds vary these by up to about 10%, so don't tune your code to the practice counts.

**Between practice rounds**

The producer exits after `EOS`, but Redis and Kafka keep the last round's data: Redis keeps its keys, and the `swipes` topic still holds old rounds. Start each round with a clean stack:

```
docker compose down -v
docker compose up
```

`-v` deletes the Kafka and Redis data. Your log files in `logs/` are kept.

**Your one production run**

- Connect before a production round starts. Your run begins when you receive that round's `BOS`. Connecting and disconnecting before `BOS` doesn't use up your run.
- After `EOS`, the server closes your connection, and any later connection is refused.
- Only one connection per token at a time.
- The last production round starts at **11:40 pm Eastern on Wednesday, December 9** (04:40 UTC December 10). Production closes at 11:59 pm. Don't wait for the last round: if something goes wrong, there's no later one.

**If the connection drops**

Reconnect right away, with the same URL and token. If you were in the middle of a round, you rejoin it where the stream is now (on production, it's still your same run, and `HELLO` says `"in_progress"`). Anything sent while you were disconnected is lost.

This stream does not support cursors. Unlike Bluesky's Jetstream in the [reference producer](#reference-code), you can't ask it to resume from a timestamp or replay missed messages. The provided producer reconnects immediately and has no cursor logic.

| HTTP Code | Meaning | What To Do |
|---|---|---|
| 401 | bad or missing token | stop |
| 403 | production run already used, or production closed | stop |
| 409 | another connection with your token is still open (common right after a drop) | retry |
| 503 | server not ready | retry |

The fields you will see most:

| Field | Meaning |
|---|---|
| `type` | `"HELLO"`, `"BOS"`, `"swipe"`, `"cardholder_note"` or `"EOS"` |
| `txn_id` | unique transaction ID (no ordering information) |
| `card_id` | the card used |
| `merchant_id`, `merchant_name`, `category` | where it was used. `category` values include `grocery`, `restaurant`, `electronics`, `gift_card`, `transit`, `venue`, `online_retail` |
| `channel` | `"in_person"` or `"online"` |
| `amount`, `currency` | amount and currency (always `"USD"`) |
| `lat`, `lon` | merchant location (for `online`, the merchant's registered address) |
| `event_time` | when the swipe happened or the note was posted (UTC, ms). **This is the clock you work in.** |
| `note_id`, `text` | (`cardholder_note` only) the note's ID and the cardholder's free text. Dates in the text may be absolute ("Jan 6 to Jan 12", "01/06-01/12") or relative to the note's date ("from today through Sunday") |

#### Message formats

All messages are JSON text frames with a `type` field.

**`HELLO`**, sent once, only to you, on connect:

```json
{"type":"HELLO","endpoint":"practice","student_id":"abc1de","server_time":"2026-11-22T14:11:31Z","status":"waiting",
 "round_id":"20261122T142000Z","round_start":"2026-11-22T14:20:00Z","starts_in_secs":509}
```

The round fields describe the round this connection will receive. `status` is one of:

- `"waiting"`: that round has not started. If you connected while another round was streaming, this is the next round, and nothing is sent until its `BOS`.
- `"streaming"`: you reconnected during a round whose `BOS` you already received, and you rejoin it where the stream is now. `starts_in_secs` is 0.
- `"preparing"`: the server just started. The round fields are null.

On `/production`, `HELLO` also has `production_run`: `"unused"` (your one run starts with the next `BOS`) or `"in_progress"` (you reconnected to your run). Production round IDs start with `prod-`. Do not write `HELLO` to your swipe topic.

**`BOS`**, start of round. `venue_events` lists the day's scheduled events at stadiums and concert venues (used by pattern 4):

```json
{"type":"BOS","round_id":"20261116T142000Z","sim_date":"2030-01-08",
 "venue_events":[{"merchant_id":"M-98999","merchant_name":"Iron Corner venue","event_start":"2030-01-08T14:45:00.000Z"}]}
```

**`swipe`**, one card transaction:

```json
{"type":"swipe","txn_id":"tx093b93ee7595","card_id":"C-017747","merchant_id":"M-91327",
 "merchant_name":"Willow Street retail","category":"retail","channel":"in_person",
 "amount":24.4,"currency":"USD","lat":38.09871,"lon":-78.52898,
 "event_time":"2030-01-08T09:14:01.077Z"}
```

**`cardholder_note`**, free text from a cardholder about a card:

```json
{"type":"cardholder_note","note_id":"nt3f09a1c2b4","card_id":"C-017747",
 "text":"Heads up: my husband will be using our card in Phoenix from today through Friday. I'm staying home.",
 "event_time":"2030-01-08T11:16:10.512Z"}
```

**`EOS`**, end of round. `total_events` is the exact number of data messages sent between `BOS` and `EOS` (`swipes` + `notes` + `duplicates`):

```json
{"type":"EOS","total_events":201080,"swipes":200000,"notes":90,"duplicates":990}
```

## What to build

A stack that starts with `docker compose up` and contains at least:

- [x] **Producer (provided):** `producer/main.py` connects to the WebSocket and writes every message, losslessly, to Kafka. It works as is, and you may modify it. What it gives your consumers:
  - Topic `swipes`, 1 partition, 1-hour retention.
  - Key: `card_id` (`BOS` and `EOS` have no key). Value: the message's original JSON.
  - `BOS` and `EOS` are passed through. `HELLO` is dropped.
  - `EOS` has one added field, `events_received`: the number of data messages (swipes and notes) the producer received from the WebSocket. Your submitter can send this value in `/submit`.
  - No Kafka timestamp is set from `event_time` (the simulated date is in a future year, different each round, and Redpanda rejects future timestamps). Read `event_time` from the message value.

  You may change the partition count, partition key and topic retention. Explain your choices in your Canvas answers.
- [ ] **Detector(s):** A consumer of `swipes`, keep state in Redis, and write alerts to a `fraud-alerts` topic. **One detector consumer is enough if it keeps up; more is optional.**
- [ ] **Alert sender and submitter:** sends each alert from `fraud-alerts` to the grader **as soon as it is raised**, during the round. When `EOS` arrives, it waits for your consumers to finish, sends any remaining alerts, and then POSTs a final "done" message (see [Submission](#submission)). This must run automatically. You may not assemble the answer by hand.
- [ ] **Metrics log:** records running message counts throughout the run. Your Canvas answers depend on it (see [Canvas questions](#2-canvas-questions)). Write it to a file in a folder mounted from your laptop. The provided producer already logs its received, produced and delivered counts every 10 seconds to `logs/producer-<endpoint>-<timestamp>.log`. You need to add a running count of alerts written to `fraud-alerts`. The `consumer` service mounts the same `logs/` folder, so write your alert counts to a file in `logs/` from your consumer code. Container output from `docker compose logs` is deleted by `docker compose down`.

The detector(s) and the alert sender may run in one script and one container (the provided `consumer` service) or in separate ones. Either way, keep them as separate functions or modules, and pass alerts through the `fraud-alerts` topic, not in memory.

You choose how to design your Python modules, topic partitioning, Redis data structures and topic TTLs, including any changes to the provided producer. You will explain those choices in your Canvas answers.

### Reference code

The course repo, [uvasds-systems/ds3022](https://github.com/uvasds-systems/ds3022), has working examples of each piece of this stack. Start from these instead of from scratch.

**Producer** (the provided producer is built from these; read them before you modify it)
- [`06_kafka/bluesky/bluesky-producer.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/bluesky/bluesky-producer.py): reads a WebSocket and publishes to Kafka with quixstreams, and reconnects with backoff when the connection drops. The Kafka publishing is commented out; the notes at the top of the file explain how to turn it on.
- [`06_kafka/throughput/backpressure-threaded.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/throughput/backpressure-threaded.py): buffers incoming messages so slow processing doesn't hold up reading from the socket.
- [`06_kafka/throughput/`](https://github.com/uvasds-systems/ds3022/tree/main/06_kafka/throughput): files `1-` through `5-` each show a common mistake that makes a producer fall behind.

**Detectors**
- [`06_kafka/bluesky/bluesky-consumer.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/bluesky/bluesky-consumer.py): a quixstreams consumer that keeps counts in Redis.
- [`06_kafka/partitions/consume.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/partitions/consume.py): several consumers splitting a topic's partitions in one consumer group.
- [`06_kafka/windowing/synthetic_sliding_windows.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/windowing/synthetic_sliding_windows.py): sliding windows on event time, with a grace period for late events (useful for pattern 2). To window on `event_time`, pass a `timestamp_extractor` to `app.topic(...)` that reads `event_time` from the message value.

**Redis**
- [`07_redis/basics.py`](https://github.com/uvasds-systems/ds3022/blob/main/07_redis/basics.py): setting keys and expiry times (TTLs).
- [`07_redis/geosearch.py`](https://github.com/uvasds-systems/ds3022/blob/main/07_redis/geosearch.py): Redis geo commands, including distance between points (useful for pattern 1).

These examples connect to a 3-broker cluster from your laptop (`127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092`). In this project there is one broker. From inside a container, connect to `redpanda:9092` for Kafka and `redis:6379` for Redis. From your laptop, use `127.0.0.1:19092` and `127.0.0.1:6379`.

**If you use Claude Code or another coding assistant:** clone the course repo next to this one (`git clone https://github.com/uvasds-systems/ds3022.git`) and tell your assistant to read the files listed above before writing your detectors or changing the producer. They show the libraries and patterns used in this course (quixstreams, redis-py, `websocket-client`), and your assistant will match them more closely if it reads them first.

**Limit Docker Desktop to 2 CPUs and 4 GB of memory.** Go to Settings → Resources and set the CPU limit to 2 and the memory limit to 4 GB. Build and test with those limits in place. Your whole stack has to run inside them.

## Keeping up with the stream

Your pipeline needs to handle at least **500 messages a second** (see [Things to know up front](#things-to-know-up-front)). If it can't, it falls behind at the end of the round, right when you need to finish and submit within 60 seconds. Every practice `/submit` reply includes `secs_after_eos`, so check how much margin you have before the graded run.

**Common reasons pipelines fall behind:**
- One Redis call per operation. Instead, send several at once.
- Committing Kafka offsets after every message. Commit in batches.
- Calling the LLM while processing swipes. Keep it as a separate call. This is a good place for `async`.

**Memory.** Give Redpanda a memory limit (`--memory`) and Redis a `maxmemory` setting, so neither grows until Docker kills it. Check usage with `docker stats`.

**Running several consumers (optional).** One consumer is fine if it keeps up with 500 messages a second, and it avoids the coordination problems below. If yours can't keep up, splitting `swipes` into partitions and running more than one consumer is a good way to speed things up. If you do:
- Pick a partition key that fits your detectors. Keying by `card_id` keeps each card's swipes and notes together, but merchant bursts (pattern 4) then need a second topic keyed by `merchant_id`, or shared state in Redis.
- `EOS` is one message, so it only lands on one partition. Before submitting, your submitter has to know that **every** consumer is done. You can write `EOS` to every partition, wait until no messages arrive for some number of seconds, or check that every partition has zero consumer lag. Explain your choice in your Canvas answers.

---

# Detecting fraud patterns 1–4

These four patterns are the only ones graded. **Patterns 1 and 2 are required** and worth 25 points each. **Patterns 3 and 4 are optional extra credit:** one of them can earn 1 point toward your course grade, separate from this project's 100 points (see [Grading](#grading)). Each one has legitimate activity mixed in that looks similar. You're scored on precision (your alerts are real fraud) and recall (you caught the fraud in time), separately for each pattern. The two are combined into an **F1 score**, a number from 0 to 1 that is only high when precision and recall are both high. See [How you are scored](#how-you-are-scored).

## Summary of detection rules

| # | Pattern | Required | Key | What To Look For | Alert When |
|---|---|---|---|---|---|
| 1 | Impossible travel | yes | `card_id` | consecutive in-person swipes, by `event_time` | speed > 900 km/h, unless a note on the card explains it (optional) |
| 2 | Card testing | yes | `card_id` | swipes under $2.00 in any 10-minute window | 5 or more |
| 3 | Test then cash-out | optional | `card_id` | 1–2 swipes under $2.00, then a $500+ electronics or gift-card purchase within ~15 minutes | the large purchase |
| 4 | Merchant burst | optional | `merchant_id` | distinct cards in a few minutes, compared with that merchant's normal rate | dozens of cards, many times normal (not venues during scheduled events) |

Patterns 1 and 2 have exact thresholds. Patterns 3 and 4 are looser on purpose: tune them using the practice rounds.

## Rules that apply to every pattern

1. **Use `event_time` as your clock.** Never use arrival time or the time on your computer. Simulated time runs much faster than real time, and not at a steady rate.
2. **Sort by `event_time` before comparing.** Most swipes arrive a few seconds late, thousands arrive minutes late, and a few hundred arrive hours late (in simulated time). Put each late swipe in its correct place in the card's or merchant's history, not at the end.
3. **Only `swipe` messages are transactions.** `cardholder_note` messages are only used for pattern 1.
4. **Check everything at `EOS`.** By `EOS`, every event has arrived. Evaluate any windows or partial sequences you're still holding, or you'll miss fraud that happens late in the day.
5. **Don't keep more history than you need.** Keep enough for your longest rule, plus some room for late data, and let the rest expire (for example, with Redis TTLs).
6. **Ignore duplicates.** About 0.5% of swipes are sent twice with the same `txn_id`. A duplicate always arrives within 5 simulated seconds of the original (not real seconds). Count each `txn_id` once, or a duplicated swipe can push an innocent card over a threshold.
7. **One alert per incident.** As more swipes arrive, the same incident can trigger a rule several times. Send only one alert for it.

---

## 1. Fraud Type: Impossible travel

The same card is used in person at two places too far apart for the time between the swipes.

| Step | Field | Rule |
|---|---|---|
| Filter | `channel` | `"in_person"` only. Ignore `"online"` swipes |
| Key by | `card_id` | |
| Compare | `lat`, `lon`, `event_time` | each swipe with the **previous in-person swipe on the same card, by event time** |
| Distance | | great-circle (haversine) distance in km, Earth radius 6371 km |
| Speed | | `distance_km / hours_between_event_times` |
| Alert if | | **speed > 900 km/h**, or the time difference is 0 and the distance is above 0 |

**Report:** `card_id`, and the `txn_id` and `event_time` of the later swipe.

**Watch out for:**
- **Online purchases.** Their `lat`/`lon` is the merchant's home address, not where the card was. Including them causes thousands of false alerts.
- **Real travelers.** A swipe in one city and another 1,000+ km away several hours later is a normal flight. Only the speed tells them apart.
- **Shared cards (optional).** Some cards have a second user (a spouse, child or business partner) in another city. Their swipes fail the speed check but are legitimate. The only evidence is an earlier `cardholder_note` on that card. Skip the alert only if a note on the same `card_id` names the city of the remote swipe **and** its dates include the swipe's date. Handling this is optional: if you skip it, you alert on these cards too, which lowers your pattern 1 precision somewhat but costs nothing else.

**State per card:** recent in-person swipes (`event_time`, `lat`, `lon`, `txn_id`) for a few simulated hours, plus any notes on the card that cover today.

### Cardholder notes and the LLM

**This part is optional.** Without it, you lose some pattern 1 precision on shared cards and nothing else. Build your other detectors first and add this only if you have time.

Notes are free text, so use a language model to pull out the city and dates. Only pattern 1 needs this. A note that explains remote swipes is always posted before those swipes, and notes are never late, so if you process notes as they arrive you'll usually have the answer in time.

Use a free hosted model from NVIDIA:

- **Get a key.** Sign in at [build.nvidia.com](https://build.nvidia.com), open any model's page, and generate a free API key. Save it as `NVIDIA_API_KEY` (see [Authentication](#authentication)) and send it as `Authorization: Bearer <key>`. The API works like OpenAI's, with base URL `https://integrate.api.nvidia.com/v1`.
- **Pick a model.** Use `nvidia/nemotron-3.5-super-vl-120b-a12b` with reasoning off (`"chat_template_kwargs": {"enable_thinking": false}`) and `max_tokens` of about 512. With reasoning on, the token budget can run out before the answer, and `content` comes back empty. Models on the NVIDIA catalog are retired from time to time (a retired model returns HTTP 410), so test your model before a round.
- **Stay under the rate limit.** The free account allows **40 requests a minute**. There are about 90 notes per round, at most about 15 a minute, so one call per note is fine. **Never call the model once per swipe.**
- **Ask for JSON**, such as `{"is_travel": true, "city": "Phoenix", "start": "2030-01-06", "end": "2030-01-10"}`. Include the note's `event_time` so the model can work out "today" or "Sunday". Check the reply, and retry or skip if it's malformed. Don't let one bad reply crash your consumer.
- **Don't make swipes wait.** A call takes seconds and can fail. Call the model asynchronously or from a separate consumer, and decide what to do with a pattern 1 alert while its card's note is still being processed.
- **Match by distance.** Turn the city into coordinates (ask the model for approximate `lat`/`lon`, or use a small lookup table). A remote swipe within about 100 km of that point counts as a match.
- **Be consistent.** Use temperature 0 and note which model you used.

---

## 2. Fraud Type: Card testing

A thief checks that a stolen card works by making many tiny purchases in a short time.

| Step | Field | Rule |
|---|---|---|
| Filter | `amount` | **`amount < 2.00`**, online or in person |
| Key by | `card_id` | |
| Window | `event_time` | any **10-minute** span. Use a sliding window, not fixed buckets, which can split a burst in two |
| Alert if | | **5 or more** tiny swipes on one card within 10 minutes |

**Report:** `card_id`, the `txn_id`s in the window, and the `event_time` of the fifth tiny swipe.

**Watch out for:**
- **Transit commuters.** Transit fares are small and repeat through the day, but they're at one or two merchants and 30+ minutes apart. Counting tiny swipes per day, instead of per 10 minutes, flags them.
- **Late probes.** If one swipe in a burst arrives minutes late, counting by arrival makes the burst look like 4 swipes and then 1, and you miss it.

**State per card:** `event_time` and `txn_id` of tiny swipes from the last 10+ minutes.

---

## 3. Fraud Type: Test then cash-out

A thief makes one or two tiny test purchases, then, within minutes, a large purchase of something easy to resell.

**Optional extra credit.** Patterns 3 and 4 are worth 1 point toward your course grade, and only one of them counts (see [Grading](#grading)).

| Step | Field | Rule |
|---|---|---|
| Key by | `card_id` | |
| Probe | `amount` | **1 or 2** swipes with `amount < 2.00` |
| Cash-out | `amount`, `category` | **`amount >= 500.00`** and `category` is **`"electronics"` or `"gift_card"`** |
| Timing | `event_time` | cash-out comes **after** the probes, **within about 15 minutes** of the last one |
| Alert on | | the cash-out swipe. Either step can be online or in person |

**Report:** `card_id`, and the `txn_id` and `event_time` of the large purchase.

**Watch out for:**
- **Normal big purchases.** People buy laptops and gift cards. A large purchase with **no** tiny swipe shortly before it isn't fraud.
- **Card testing.** Five or more tiny swipes is pattern 2, not this one.
- **Arrival order.** The large purchase can arrive before its probes. Hold it for a while so a late probe can still match, and decide by `EOS` at the latest.

Pattern 2 also tracks tiny swipes per card, so consider sharing that history instead of building it twice.

**State per card:** tiny swipes from the last ~15 minutes, and any large electronics or gift-card purchase waiting for a match.

---

## 4. Fraud Type: Merchant burst

A compromised merchant terminal suddenly processes many **different** cards in a few minutes, far more than that merchant normally sees.

**Optional extra credit.** Patterns 3 and 4 are worth 1 point toward your course grade, and only one of them counts. This is the hardest pattern, so it has a lower bar: an F1 of **0.75** earns the full point (see [Grading](#grading)). A simple per-merchant baseline is enough to reach it.

| Step | Field | Rule |
|---|---|---|
| Key by | `merchant_id` | **not** `card_id` |
| Count | `card_id` | **distinct** cards per merchant in a short sliding window (a few minutes) |
| Baseline | | that merchant's own normal rate, for example over the previous few hours |
| Alert if | | the short-window count is **dozens of cards** and **many times** the merchant's baseline |
| Exclude | `category`, `BOS.venue_events` | `"venue"` swipes in the hour around a scheduled `event_start` |

**Report:** `merchant_id`, and the `event_time` of the swipe that pushed the count over your threshold (not the start of your window).

**Watch out for:**
- **Busy merchants.** Popular grocery stores and coffee shops see dozens of cards in 10 minutes at peak times. A single threshold for every merchant flags them. Compare each merchant with its own baseline.
- **Venue crowds.** Stadiums and concert venues get a rush of cards before each event. The `BOS` message lists the day's events in `venue_events`, with each venue's `merchant_id` and `event_start`. A surge in the hour around `event_start` is a crowd, not fraud.
- **Repeat cards.** Count distinct cards, not swipes.

**Partitioning:** if your swipes topic is keyed by `card_id`, one merchant's swipes are spread across partitions. Either add a second topic keyed by `merchant_id`, or explain in your Canvas answers what shortcut you took instead.

**State per merchant:** cards seen in the short window, plus a running count or rate for the baseline.

---

# Deliverables

| # | Deliverable | When |
|---|---|---|
| 1 | **Graded-run alerts and submission** (automatic, from your stack) | alerts during the round; final submission within 60 seconds of the graded round's `EOS` |
| 2 | **Canvas questions** (7 questions, 2 of them ungraded) | after the graded run, by the deadline announced in class |
| 3 | **Code repository** | with your Canvas answers |

### 1. Graded-run submission

The graded run is your one production run (see [Stream / Endpoint Details](#stream--endpoint-details)), in any production round you choose that starts by **11:40 pm Eastern on Wednesday, December 9** (the last production round; production closes at 11:59 pm). Each production round uses a seed nobody has seen. You get one attempt: bring your stack up, connect to `/production` before a round starts, and let it run. Alerts are scored only if they arrive in time (see [Submission](#submission)), and your final submission must arrive within **60 seconds of `EOS`**.

For the graded round, the grader confirms that your submission was received but does **not** return scores. Scores are released after the Canvas deadline.

### 2. Canvas questions

Answer these in Canvas after your graded run, **before** you see your scores. If you work in a pair, each partner answers separately. Part B asks for numbers from your own logs, so during the graded run your stack must record, at least every 10 seconds of real time, running totals of swipes produced to Kafka and alerts written to `fraud-alerts`.

**Save your logs before you run `docker compose down`.** `down` deletes the containers and their output. After your graded run, check that your log files in `logs/` are complete, and also save the container output:

```
docker compose logs > logs/production-run.log
```

Part C is graded partly on how closely your predictions match your actual scores. Your production numbers will not equal your practice numbers (see [How you are scored](#how-you-are-scored)), so base your predictions on the range you saw across practice rounds and say how you expect production to differ.

**About your submission**

1. *(Multiple choice, 0 points.)* Did you work alone or with a partner?
2. What is the URL of your code repository?

**Part A: Your design**

3. In one answer, give a couple of sentences on each of the following: your Kafka topics; their partition counts and partition keys; the Redis TTLs you chose and why each is long enough but no longer; what your pipeline does when `EOS` arrives (including how your submitter knows the detectors have finished); and how you handle late events (how long, in simulated time, you wait before deciding, and what happens to a swipe that arrives after that).

**Part B: Your graded run (from your logs)**

4. *(Multiple choice, 0 points.)* Which patterns did your graded run detect?
   - Patterns 1 and 2
   - Patterns 1, 2, and 3
   - Patterns 1, 2, and 4
5. What was `EOS.total_events`, and what was your `events_received` (data messages received from the WebSocket, duplicates included)? If they differ, where was data lost (WebSocket, producer, Kafka or consumer), and how do you know?
6. How many alerts did you submit for each pattern you implemented?

**Part C: Predictions**

7. Predict your **precision** and **recall** for each pattern you implemented (two numbers per pattern: four for patterns 1 and 2, and two more if you did pattern 3 or 4). For each value below 0.95, explain the specific mechanism you expect to cause it.

### 3. Code repository

- A private repository shared with `nmagee`, `elaineliu05`, and `tcusick8`.
- `docker compose up` brings up the whole stack with no manual steps for the entire run.
- Your logs from your **production run only** (your one graded run), committed in `logs/`. Delete your practice logs before you submit.
- A `README.md` explaining how to run it and how to point it at a different WebSocket URL and grader URL (use environment variables).
- Appropriate exception handling, logging, and function-driven code.
- Your code must not contain hard-coded answers, `card_id`s, `merchant_id`s or values from practice rounds.

### Grading

The project is worth 100 points.

**Graded run (60, scored automatically)**

| Item | Points | How It Is Measured |
|---|---|---|
| Pattern 1: impossible travel (required) | 25 | 25 × F1 ÷ 0.90, capped at 25. An F1 of 0.90 or higher earns full credit. See [How you are scored](#how-you-are-scored) for how F1 is computed. |
| Pattern 2: card testing (required) | 25 | same as pattern 1 |
| Capture all events | 5 | 5 if your `events_received` equals `EOS.total_events`; 3 if any are missing |
| On-time final submission | 5 | 5 if your first `/submit` after `EOS` arrives within 60 seconds; 3 if it is late or missing |

**Extra credit: pattern 3 or 4 (1 course point, outside the 100)**

Implement pattern 3 or pattern 4 for up to 1 extra point toward your overall course grade. Only one pattern counts; if you implement both, the higher one is used.

| Pattern | Course Points | How It Is Measured |
|---|---|---|
| 3. Test then cash-out | 1 | 1 × F1 ÷ 0.90, capped at 1 |
| 4. Merchant burst | 1 | 1 × F1 ÷ 0.75, capped at 1 |

**Code repository (20)**

| Item | Points |
|---|---|
| `docker compose up` starts the whole stack with no manual steps, within the 2 CPU / 4 GiB limit | 4 |
| Producer, detector(s), alert sender/submitter and the running-totals log are separate components, and Kafka topics are used as described in [What to build](#what-to-build) | 4 |
| State is kept in Redis with bounded TTLs; detectors use event time and handle late events | 4 |
| `EOS` handling: pending state is flushed, and the submitter confirms all consumers have finished before it submits | 4 |
| `README.md`, URLs set by environment variables, readable code, no hard-coded IDs or answers, etc. | 4 |

**Canvas answers (20)**

| Question | Points |
|---|---|
| 1. Alone or with a partner | 0 |
| 3. Your design (Part A) | 8 |
| 4. Which patterns your graded run detected | 0 |
| 5. `EOS.total_events` and `events_received` (Part B) | 4 |
| 6. Alerts submitted per pattern (Part B) | 4 |
| 7. Precision and recall predictions (Part C) | 4 |

Part B answers are checked against the server's records of your run. Question 7 is graded partly on how close your predictions are to your actual scores.

**In Canvas, question 2 (your repository URL) carries the other 80 points:** your graded run (60) and code repository (20), scored as described above.

---

# Submission

Your stack sends two kinds of requests to the grader at `http://8zbjmo41-data.pods.uvarc.io`:

| When | Request | What It Carries |
|---|---|---|
| during the round, as soon as you find fraud | `POST /alert` | per alert, or a JSON array of alerts |
| within 60 seconds after `EOS` | `POST /submit` | one final message saying you're done |
| any time during or after a practice round (optional) | `GET /status` | nothing; the reply is your score so far |

Both need these headers:

```
Authorization: Bearer <your token>
Content-Type: application/json
```

**Use one HTTP session and retry on failure.** A new connection can take 1–3 seconds to open; a reused one takes milliseconds. Create one `httpx.Client()` when your sender starts and send everything through it. If a request fails or times out, retry it. Retrying is safe: an alert sent twice is only stored once.

```python
import os, time
import httpx

GRADER = os.environ.get("GRADER_URL", "http://8zbjmo41-data.pods.uvarc.io")
session = httpx.Client()                             # one session for the whole run
session.headers["Authorization"] = f"Bearer {os.environ['WS_TOKEN']}"

def post(path, body, tries=5):
    """POST JSON to /alert or /submit, retrying on connection errors, timeouts and 5xx."""
    for i in range(tries):
        try:
            r = session.post(GRADER + path, json=body, timeout=10)
            if r.status_code < 500:
                return r                             # 200, or a 4xx to read and log
        except httpx.HTTPError as e:
            print(path, "failed:", e)
        time.sleep(0.5 * (i + 1))
    raise RuntimeError(f"{path} failed after {tries} tries")
```

### Sending alerts: `POST /alert`

Send each alert as soon as you find it. Every alert includes the `round_id` from that round's `BOS` message. One example per pattern:

```json
{"round_id": "20261204T142000Z", "pattern": "impossible_travel", "card_id": "C-017747", "txn_ids": ["tx093b93ee7595"], "event_time": "2030-01-08T09:14:01.077Z"}
{"round_id": "20261204T142000Z", "pattern": "card_testing", "card_id": "C-552019", "txn_ids": ["tx...", "tx..."], "event_time": "2030-01-08T11:02:45.310Z"}
{"round_id": "20261204T142000Z", "pattern": "test_then_cashout", "card_id": "C-310442", "txn_ids": ["tx..."], "event_time": "2030-01-08T15:40:12.004Z"}
{"round_id": "20261204T142000Z", "pattern": "merchant_burst", "merchant_id": "M-44120", "event_time": "2030-01-08T19:31:07.880Z"}
```

- `event_time` must be the time of a swipe that's part of the incident: the swipe that triggered the alert for patterns 1 and 3, or the swipe that crossed your threshold for patterns 2 and 4. A time outside the incident counts as a false positive.
- `txn_ids` is optional and not scored, but it helps you debug.
- **You can't take an alert back.** Once sent, it counts, right or wrong.
- The limit is **5,000 alerts per round**. There are only a few hundred real cases, so if you hit the limit, a detector is misfiring.

A successful reply (HTTP 200) looks like this. It never tells you whether an alert was correct.

```json
{"accepted": 1, "duplicates": 0, "stream_time": "2030-01-08T09:41:12.330Z"}
```

- `duplicates`: alerts identical to ones you already sent. They count once.
- `stream_time`: where the stream was, in simulated time, when your alert arrived. Compare it with your alert's `event_time` to see how quickly you're alerting.

| HTTP | Meaning |
|---|---|
| 400 | bad JSON, missing `round_id` or `event_time`, unknown `pattern`, or more than one `round_id` in a request |
| 401 | missing or unknown token |
| 404 | unknown `round_id` (only the last 12 rounds are accepted) |
| 409 | the round hasn't started yet |
| 429 | you've hit the 5,000-alert limit; extra alerts are thrown away |

### Final submission: `POST /submit`

After `EOS`, wait for your detectors to finish, send any remaining alerts to `/alert`, then send this:

```json
{"student_id": "abc1de", "round_id": "20261204T142000Z", "events_received": 201080}
```

- `events_received` is the number of data messages (swipes and notes, duplicates included) your producer got from the WebSocket and wrote to Kafka. The provided producer adds it to the `EOS` message as `events_received`. It should equal `EOS.total_events`. If it doesn't, you lost data.
- Don't put alerts in this message.
- **Send it within 60 seconds of `EOS`.** For your graded run, that's worth 5 points (3 if late or missing). Being late doesn't change your accuracy score.
- **Production allows only one `/submit`.** Later ones get HTTP 409, so send all your alerts first. (If a retry of your `/submit` gets a 409, your earlier attempt went through.) Practice allows as many as you like.

For a practice round, the reply includes your score:

```json
{
  "status": "received",
  "round_id": "20261204T142000Z",
  "student_id": "abc1de",
  "secs_after_eos": 4.2,
  "on_time": true,
  "events_received": 201080,
  "total_events": 201080,
  "alerts_received": 412,
  "score": {
    "score": 0.812,
    "patterns": {
      "card_testing": {
        "alerts": 120, "false_positives": 15,
        "cases": 107, "cases_found": 98, "cases_found_late": 4,
        "precision": 0.875, "recall": 0.916, "f1": 0.895
      },
      "impossible_travel": { "...": "same fields" },
      "test_then_cashout": { "...": "same fields" },
      "merchant_burst":    { "...": "same fields" }
    }
  }
}
```

- `score.score` is your round score (see [How you are scored](#how-you-are-scored)).
- `cases_found` counts cases you caught on time. `cases_found_late` counts cases you caught too late to count toward recall.
- You can submit for any of the last 12 practice rounds, as many times as you like.
- For your production round, the reply only confirms receipt (`status`, `round_id`, `student_id`, `secs_after_eos`, `on_time`, `alerts_received`). Scores come out after the Canvas deadline.

| HTTP | Meaning |
|---|---|
| 400 | bad JSON, missing `round_id`, or alerts included |
| 401 | missing or unknown token |
| 404 | unknown `round_id` |
| 409 | `EOS` hasn't been sent yet for that round, or your production run already has a submission |

### Checking your progress: `GET /status`

During a practice round, `GET /status` shows how your alerts are scoring so far, so you don't have to wait for `EOS` to find a problem. It needs only the `Authorization` header.

```python
r = session.get(GRADER + "/status", timeout=10)      # the current practice round
r = session.get(GRADER + "/status", params={"round_id": "20261204T142000Z"}, timeout=10)   # one of the last 12
```

A reply mid-round looks like this (two patterns shown):

```json
{
  "round_id": "20261204T142000Z",
  "student_id": "abc1de",
  "status": "streaming",
  "stream_time": "2030-03-17T06:47:50.967Z",
  "secs_elapsed": 286,
  "alerts_received": 14,
  "score": {
    "score": 0.41,
    "patterns": {
      "card_testing": {
        "alerts": 6, "false_positives": 1,
        "cases_released": 7, "cases_due": 5, "cases_total": 107,
        "cases_found": 4, "cases_found_late": 0,
        "precision": 0.833, "recall": 0.8, "f1": 0.816
      },
      "impossible_travel": {
        "alerts": 0, "false_positives": 0,
        "cases_released": 1, "cases_due": 1, "cases_total": 107,
        "cases_found": 0, "cases_found_late": 0,
        "precision": null, "recall": 0.0, "f1": 0.0
      }
    }
  }
}
```

- Three case counts, per pattern:
  - `cases_released`: cases whose swipes have all been sent, so your detector could have found them.
  - `cases_due`: cases you **should have caught by now**, because their on-time window (see [How you are scored](#how-you-are-scored)) has closed. Cases you caught early are included too. This is the denominator for `recall` (`cases_found ÷ cases_due`), so recall isn't low early in the round just because recent cases are still within their window.
  - `cases_total`: every case planted in the round.

  `cases_released − cases_due` is roughly how many released cases you can still catch on time.
- `precision` is `null` until you send an alert for that pattern, and `recall` is `null` until a case is due. Handle `null` if your code reads these.
- After `EOS`, `status` changes from `"streaming"` to `"ended"`, `secs_after_eos` replaces `secs_elapsed`, and all three case counts equal the total. The numbers then match what `/submit` returns, where the total is called `cases`.
- It gives counts only. It never tells you which cases you missed or which alerts were wrong; use the per-pattern numbers to decide which detector to look at.
- **Practice only.** Production rounds return 403 and are scored after the deadline.
- **One request per 10 seconds per token.** Check it now and then (for example, every minute or two); don't poll it in a loop.

| HTTP | Meaning |
|---|---|
| 401 | missing or unknown token |
| 403 | `round_id` is a production round |
| 404 | unknown `round_id` (only the last 12 rounds are kept) |
| 429 | less than 10 seconds since your last `/status`; the reply's `retry_after_secs` says how long to wait |

### How you are scored

**Matching.** Each planted fraud case has a card (or a merchant, for bursts) and a time window running from the case's first swipe to its last. Your alert matches a case if it has the same pattern, names the same card or merchant, and its `event_time` falls inside that window. Each case counts once, however many alerts match it. An alert that matches no case is a false positive.

**Timeliness.** A case becomes detectable when its last swipe is sent. Your alert is **on time** if it arrives before the stream has moved more than **2 simulated hours** past that point. For cases near the end of the day, alerts sent within 60 seconds after `EOS` also count as on time. A late alert isn't a false positive, but it doesn't count toward recall.

Two simulated hours can be as long as 3 real minutes early in the round, or as short as 25 real seconds near the end. If you save up alerts and send them all at `EOS`, you'll score almost nothing.

**Score.** For each pattern:

| Measure | Definition |
|---|---|
| precision | alerts that match a case (on time or late) ÷ alerts you sent |
| recall | cases caught on time ÷ cases planted |
| F1 | 2 × precision × recall ÷ (precision + recall); 0 if you sent no alerts or caught nothing |

Your **round score** in the grader's reply is the average of the four F1 values, from 0 to 1. It is a practice aid, not your grade: if you skip patterns 3 and 4, it can't go above 0.5, so read the per-pattern F1 values instead. Each pattern counts the same, no matter how many cases it has. Alerting on everything gets high recall but terrible precision; being too cautious does the opposite. [Grading](#grading) explains how F1 turns into points.

**Your production score will differ from practice.** Every round has different cards, merchants and timing, and production also has different counts (see [Practice vs. production](#stream--endpoint-details)). Run several practice rounds and look at the range of scores, not just your best one. Rules tuned too tightly to practice data tend to do worse in production.
