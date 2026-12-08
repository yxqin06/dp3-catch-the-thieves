"""
Consumer: reads swipes from Kafka and detects fraud pattern 1, impossible travel.

Each suspected case is logged and written to the fraud-alerts topic. At EOS an EOS marker is written
to fraud-alerts after the last alert. The alert sender (alerts.py) runs as a thread in this process,
reads fraud-alerts with its own consumer group, POSTs alerts to the grader, and then POSTs /submit.
The note parser (notes.py) runs as another thread and uses an LLM to read cardholder notes, so
shared cards (a second user in another city) are not alerted on.
A running count is logged every REPORT_EVERY seconds.

Poll loop adapted from ds3022 06_kafka/bluesky/bluesky-consumer.py; Redis TTLs from 07_redis/basics.py;
distances from Redis GEO commands (07_redis/geosearch.py).
Messages are handled in small batches so each batch needs only a few Redis round trips (pipelines).

Redis keys:
  seen:{txn_id}      dedup marker, SET NX, expires after DEDUP_TTL real seconds
  travel:{card_id}   sorted set of in-person swipes, score = event_time (ms), member = txn_id
  geo:{card_id}      GEO set of the same swipes (member = txn_id), used for GEODIST; the note
                     parser also adds note cities here (member = note:{note_id})
  notes:{card_id}    travel notes parsed by the LLM (notes.py): city and dates
  note_pending:{id}  set while a card's note is being parsed; that card's suspects are held
  alerts:{card_id}   sorted set of this card's alert times (ms); a new alert within
                     SUPPRESS_MS of an earlier one is the same incident and is not sent
  tiny:{card_id}     sorted set of this card's swipes under $2.00 (any channel), score = event_time
                     (ms), member = txn_id (pattern 2, card testing)
  ct_alerts:{card_id}  sorted set of this card's card-testing alert times (ms); suppresses repeats
  big:{card_id}      sorted set of this card's cash-out candidates (>= $500 electronics/gift_card),
                     score = event_time (ms), member = txn_id (pattern 3, test then cash-out)
  co_alerted:{txn_id}  set once a cash-out has been alerted, so rechecks never alert twice
"""

import json
import math
import os
import threading
import time
import traceback
from datetime import datetime, timezone

import redis
from quixstreams import Application
from quixstreams.models import TopicConfig

from notes import NoteParser
from alerts import AlertSender


KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])

TOPIC_NAME = "swipes"
ALERTS_TOPIC = "fraud-alerts"
ALERTS_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same as swipes
HISTORY_MS = 12 * 60 * 60 * 1000  # keep 12 simulated hours of in-person swipes per card
SUPPRESS_MS = 2 * 60 * 60 * 1000  # one alert per card per 2 simulated hours (one incident)
DEDUP_TTL = 10 * 60               # real seconds; duplicates arrive within 5 simulated seconds
KEY_TTL = 30 * 60                 # real seconds; backstop for travel:/geo:/alerts: keys (a round is ~19 min)
MAX_SPEED_KMH = 900
NOTE_RADIUS_KM = 100              # a swipe this close to a note's city matches the note
HOLD_SECS = 10                    # real seconds to hold a suspect while its card's note is parsed
BATCH_SIZE = 500                  # max messages per batch
BATCH_WAIT = 0.5                  # max real seconds to fill a batch
TINY_AMOUNT = 2.00                # pattern 2: a "tiny" swipe is under this many dollars
CT_MIN_SWIPES = 5                 # pattern 2: this many tiny swipes ...
CT_WINDOW_MS = 10 * 60 * 1000     # ... within this span of simulated time is card testing
CASHOUT_MIN = 500.00              # pattern 3: a cash-out is at least this many dollars ...
CASHOUT_CATEGORIES = {"electronics", "gift_card"}  # ... in one of these categories
CO_WINDOW_MS = 15 * 60 * 1000     # pattern 3: probes come at most this long before the cash-out
CO_MAX_PROBES = 2                 # pattern 3: 1 or 2 tiny swipes; 5+ is card testing (pattern 2)
REPORT_EVERY = 10                 # real seconds between metrics log lines

# Running totals, written by the main thread and read by the reporter thread
stats = {"messages": 0, "swipes": 0, "in_person": 0, "duplicates": 0,
         "suspected": 0, "suppressed": 0, "excused": 0, "alerts_written": 0,
         "tiny": 0, "ct_suspected": 0, "ct_suppressed": 0, "big": 0, "co_suspected": 0}
round_state = {"round_id": None}  # set from BOS; every alert carries it
held_suspects = []                # suspects waiting (<= HOLD_SECS) for a note to finish parsing


# One log file per run, e.g. logs/consumer-20261204-142000.log (./logs on the host, see docker-compose.yml)
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/consumer-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [consumer] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def reporter():
    """Log running totals every REPORT_EVERY seconds."""
    while True:
        time.sleep(REPORT_EVERY)
        log(f"messages={stats['messages']} swipes={stats['swipes']} in_person={stats['in_person']} "
            f"duplicates={stats['duplicates']} suspected_travel={stats['suspected']} "
            f"suppressed={stats['suppressed']} excused={stats['excused']} held={len(held_suspects)} "
            f"tiny={stats['tiny']} suspected_testing={stats['ct_suspected']} "
            f"suppressed_testing={stats['ct_suppressed']} "
            f"cashouts={stats['big']} suspected_cashout={stats['co_suspected']} "
            f"alerts_written={stats['alerts_written']}")


# ---------- Helpers ----------

def to_ms(event_time):
    """Convert an ISO event_time like '2030-01-08T09:14:01.077Z' to epoch milliseconds."""
    return int(datetime.fromisoformat(event_time).timestamp() * 1000)


def to_iso(ms):
    """Convert epoch milliseconds back to the stream's format, e.g. '2030-01-08T09:14:01.077Z'."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def nearest(candidates, swipe, before):
    """
    Pick the neighbor immediately before (or after) swipe in the card's history.
    Order is (event_time, txn_id), the same order Redis uses, so ties are handled consistently.
    """
    me = (swipe["ms"], swipe["txn_id"])
    if before:
        older = [c for c in candidates if c < me]
        return max(older, default=None)
    newer = [c for c in candidates if c > me]
    return min(newer, default=None)


# ---------- Detection ----------

def drop_duplicates(r, swipes):
    """Return only swipes whose txn_id has not been seen before (pipeline 1)."""
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        pipe.set(f"seen:{s['txn_id']}", 1, nx=True, ex=DEDUP_TTL)
    results = pipe.execute()
    new = [s for s, ok in zip(swipes, results) if ok]
    stats["duplicates"] += len(swipes) - len(new)
    return new


def store_and_find_pairs(r, swipes):
    """
    Add each swipe to its card's time-ordered history and GEO set, trim old history, and find
    the swipes just before and after it by event time (pipeline 2). A late swipe can land between
    two stored swipes, so both pairs are returned.
    Returns a list of (card_id, earlier, later), where earlier/later are (ms, txn_id).
    """
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        travel, geo = f"travel:{s['card_id']}", f"geo:{s['card_id']}"
        pipe.zadd(travel, {s["txn_id"]: s["ms"]})
        pipe.zremrangebyscore(travel, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(travel, KEY_TTL)
        pipe.geoadd(geo, [s["lon"], s["lat"], s["txn_id"]])
        pipe.expire(geo, KEY_TTL)
    for s in swipes:
        travel = f"travel:{s['card_id']}"
        # 3 on each side so a tie on event_time can't hide the true neighbour
        pipe.zrevrangebyscore(travel, s["ms"], "-inf", start=0, num=3, withscores=True)
        pipe.zrangebyscore(travel, s["ms"], "+inf", start=0, num=3, withscores=True)
    lookups = pipe.execute()[5 * len(swipes):]

    pairs = set()
    for i, s in enumerate(swipes):
        raw = lookups[2 * i] + lookups[2 * i + 1]
        candidates = [(int(score), txn_id) for txn_id, score in raw]
        me = (s["ms"], s["txn_id"])
        prev = nearest(candidates, s, before=True)
        nxt = nearest(candidates, s, before=False)
        if prev:
            pairs.add((s["card_id"], prev, me))
        if nxt:
            pairs.add((s["card_id"], me, nxt))
    return list(pairs)


def find_suspects(r, pairs):
    """
    Measure each pair with GEODIST (pipeline 3) and keep the impossible ones:
    speed > MAX_SPEED_KMH, or no time between swipes but some distance.
    The later swipe of a fast pair is the one reported.
    """
    if not pairs:
        return []
    pipe = r.pipeline(transaction=False)
    for card_id, earlier, later in pairs:
        pipe.geodist(f"geo:{card_id}", earlier[1], later[1], unit="km")
    suspects = []
    for (card_id, earlier, later), km in zip(pairs, pipe.execute()):
        if km is None:  # a member expired from the GEO set
            continue
        hours = (later[0] - earlier[0]) / 3_600_000
        if hours == 0:
            speed = math.inf if km > 0 else 0
        else:
            speed = km / hours
        if speed > MAX_SPEED_KMH:
            suspects.append({"card_id": card_id, "txn_id": later[1], "ms": later[0], "speed": speed,
                             "earlier_txn": earlier[1], "earlier_ms": earlier[0]})
    return suspects


def check_notes(r, suspects):
    """
    Decide which suspects a cardholder note explains (shared cards). Pipelines 4a and 4b.

    A suspect is excused if EITHER swipe of the fast pair is within NOTE_RADIUS_KM of a travel
    note's city and that swipe's date is within the note's dates. Either swipe, because the
    return leg (remote -> home) has its later swipe at home.
    While a card's note is still being parsed (note_pending), its suspects are held for up to
    HOLD_SECS real seconds, then decided with whatever notes exist.

    Returns (ready, excused, held): suspects to alert on, suspects explained by a note,
    and suspects to check again on the next batch.
    """
    if not suspects:
        return [], [], []
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.lrange(f"notes:{s['card_id']}", 0, -1)
        pipe.exists(f"note_pending:{s['card_id']}")
    results = pipe.execute()

    now = time.time()
    ready, held, to_measure = [], [], []
    for i, s in enumerate(suspects):
        notes, pending = [json.loads(n) for n in results[2 * i]], results[2 * i + 1]
        s.setdefault("held_since", now)
        if pending and now - s["held_since"] < HOLD_SECS:
            held.append(s)
        elif not notes:
            ready.append(s)
        else:
            to_measure.append((s, notes))

    # Distance from each note's city to each swipe of the pair (the city is in geo:{card_id})
    pipe = r.pipeline(transaction=False)
    checks = []
    for s, notes in to_measure:
        for n in notes:
            for txn_id, ms in ((s["txn_id"], s["ms"]), (s["earlier_txn"], s["earlier_ms"])):
                pipe.geodist(f"geo:{s['card_id']}", f"note:{n['note_id']}", txn_id, unit="km")
                checks.append((s, n, to_iso(ms)[:10]))
    distances = pipe.execute() if checks else []

    explained = {}  # id(suspect) -> the note that explains it
    for (s, n, swipe_date), km in zip(checks, distances):
        if km is not None and km <= NOTE_RADIUS_KM and n["start"] <= swipe_date <= n["end"]:
            explained.setdefault(id(s), n)

    excused = []
    for s, _ in to_measure:
        if id(s) in explained:
            s["note"] = explained[id(s)]
            excused.append(s)
        else:
            ready.append(s)
    return ready, excused, held


def log_excused(excused):
    """Log suspects that a cardholder note explains; they are not alerted on."""
    for s in excused:
        stats["excused"] += 1
        n = s["note"]
        log(f"EXCUSED impossible_travel card={s['card_id']} txn={s['txn_id']} "
            f"event_time={to_iso(s['ms'])} note={n['note_id']} city={n['city']} {n['start']}..{n['end']}")


def decide(r, producer, suspects):
    """Check suspects (new ones plus any held ones) against notes, then alert on the rest."""
    suspects = held_suspects + suspects
    ready, excused, held = check_notes(r, suspects)
    held_suspects[:] = held
    log_excused(excused)
    report_new_suspects(r, producer, ready)


def write_alert(producer, alert, key):
    """Produce one alert (or the EOS marker) to fraud-alerts."""
    producer.produce(topic=ALERTS_TOPIC, key=key, value=json.dumps(alert))


def report_new_suspects(r, producer, suspects):
    """
    Send at most one alert per card per incident: skip a suspect if the card already has an
    alert within SUPPRESS_MS (either side, since swipes arrive late). Pipelines 5 and 6.
    """
    if not suspects:
        return
    suspects.sort(key=lambda s: s["ms"])
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.zcount(f"alerts:{s['card_id']}", s["ms"] - SUPPRESS_MS, s["ms"] + SUPPRESS_MS)
    counts = pipe.execute()

    accepted = {}  # card_id -> alert times accepted in this batch
    pipe = r.pipeline(transaction=False)
    for s, count in zip(suspects, counts):
        stats["suspected"] += 1
        in_batch = accepted.setdefault(s["card_id"], [])
        if count > 0 or any(abs(s["ms"] - t) < SUPPRESS_MS for t in in_batch):
            stats["suppressed"] += 1
            continue
        in_batch.append(s["ms"])
        key = f"alerts:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.expire(key, KEY_TTL)

        event_time = to_iso(s["ms"])
        speed_txt = "inf" if s["speed"] == math.inf else f"{s['speed']:,.0f}"
        log(f"SUSPECTED impossible_travel card={s['card_id']} txn={s['txn_id']} "
            f"event_time={event_time} speed={speed_txt} km/h")
        alert = {"round_id": round_state["round_id"], "pattern": "impossible_travel",
                 "card_id": s["card_id"], "txn_ids": [s["txn_id"]], "event_time": event_time}
        write_alert(producer, alert, key=s["card_id"])
        stats["alerts_written"] += 1
    pipe.execute()
    producer.flush()  # deliver this batch's alerts now so the sender sees them promptly


# ---------- Pattern 2: card testing ----------

def store_tiny_and_fetch(r, tiny):
    """
    Add each tiny swipe to its card's time-ordered set (pipeline 7), then fetch the swipes within
    one window on either side of it (same pipeline round trip pattern as pattern 1). Looking both
    ways matters: a late swipe can complete a burst whose other swipes are already stored.
    Returns a list of (card_id, neighbors), neighbors = [(ms, txn_id), ...] sorted by time.
    """
    pipe = r.pipeline(transaction=False)
    for s in tiny:
        key = f"tiny:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.expire(key, KEY_TTL)
    for s in tiny:
        pipe.zrangebyscore(f"tiny:{s['card_id']}", s["ms"] - CT_WINDOW_MS, s["ms"] + CT_WINDOW_MS,
                           withscores=True)
    lookups = pipe.execute()[2 * len(tiny):]
    return [(s["card_id"], sorted((int(score), txn_id) for txn_id, score in raw))
            for s, raw in zip(tiny, lookups)]


def find_bursts(card_id, neighbors):
    """
    Slide over the card's tiny swipes: any CT_MIN_SWIPES in a row that fit inside CT_WINDOW_MS
    is card testing. The burst is reported at its last swipe (the 5th), with the txn_ids in it.
    """
    bursts = []
    for i in range(len(neighbors) - CT_MIN_SWIPES + 1):
        first, last = neighbors[i], neighbors[i + CT_MIN_SWIPES - 1]
        if last[0] - first[0] <= CT_WINDOW_MS:
            bursts.append({"card_id": card_id, "ms": last[0],
                           "txn_ids": [t for _, t in neighbors[i:i + CT_MIN_SWIPES]]})
    return bursts


def report_bursts(r, producer, bursts):
    """
    Send at most one alert per card per incident: skip a burst if the card already has a
    card-testing alert within CT_WINDOW_MS (either side, since swipes arrive late).
    """
    if not bursts:
        return
    bursts.sort(key=lambda b: b["ms"])
    pipe = r.pipeline(transaction=False)
    for b in bursts:
        pipe.zcount(f"ct_alerts:{b['card_id']}", b["ms"] - CT_WINDOW_MS, b["ms"] + CT_WINDOW_MS)
    counts = pipe.execute()

    accepted = {}  # card_id -> alert times accepted in this batch
    pipe = r.pipeline(transaction=False)
    for b, count in zip(bursts, counts):
        stats["ct_suspected"] += 1
        in_batch = accepted.setdefault(b["card_id"], [])
        if count > 0 or any(abs(b["ms"] - t) <= CT_WINDOW_MS for t in in_batch):
            stats["ct_suppressed"] += 1
            continue
        in_batch.append(b["ms"])
        key = f"ct_alerts:{b['card_id']}"
        pipe.zadd(key, {b["txn_ids"][-1]: b["ms"]})
        pipe.expire(key, KEY_TTL)

        event_time = to_iso(b["ms"])
        log(f"SUSPECTED card_testing card={b['card_id']} event_time={event_time} "
            f"swipes={len(b['txn_ids'])}")
        alert = {"round_id": round_state["round_id"], "pattern": "card_testing",
                 "card_id": b["card_id"], "txn_ids": b["txn_ids"], "event_time": event_time}
        write_alert(producer, alert, key=b["card_id"])
        stats["alerts_written"] += 1
    pipe.execute()
    producer.flush()


def detect_card_testing(r, producer, tiny):
    """Pattern 2 for one batch of (already de-duplicated) tiny swipes."""
    bursts = []
    for card_id, neighbors in store_tiny_and_fetch(r, tiny):
        bursts += find_bursts(card_id, neighbors)
    report_bursts(r, producer, bursts)


# ---------- Pattern 3: test then cash-out ----------
# Reuses the tiny:{card_id} history from pattern 2.
# A cash-out is checked when it arrives AND again when a late tiny swipe arrives before it, so
# the order the two arrive in does not matter.

def is_cashout(swipe):
    """A large purchase of something easy to resell."""
    return swipe["amount"] >= CASHOUT_MIN and swipe.get("category") in CASHOUT_CATEGORIES


def find_cashout_candidates(r, big, tiny):
    """
    Store this batch's cash-outs (pipeline 8), then list every cash-out that might now match:
    the new ones, plus any stored cash-out in the CO_WINDOW_MS after a new tiny swipe
    (that tiny swipe may be a late probe). Returns {txn_id: (card_id, event_time_ms)}.
    """
    pipe = r.pipeline(transaction=False)
    for s in big:
        key = f"big:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.expire(key, KEY_TTL)
    for s in tiny:
        pipe.zrangebyscore(f"big:{s['card_id']}", s["ms"], s["ms"] + CO_WINDOW_MS, withscores=True)
    lookups = pipe.execute()[2 * len(big):]

    candidates = {s["txn_id"]: (s["card_id"], s["ms"]) for s in big}
    for s, found in zip(tiny, lookups):
        for txn_id, score in found:
            candidates[txn_id] = (s["card_id"], int(score))
    return candidates


def find_matches(r, candidates):
    """
    For each candidate cash-out, fetch the card's tiny swipes in the CO_WINDOW_MS before it
    (pipeline 9). It matches if there are 1 or 2 of them.
    Returns a list of (txn_id, card_id, ms, probe_txn_ids).
    """
    items = list(candidates.items())
    pipe = r.pipeline(transaction=False)
    for txn_id, (card_id, ms) in items:
        # "(" makes the upper end exclusive: the probes must come before the cash-out
        pipe.zrangebyscore(f"tiny:{card_id}", ms - CO_WINDOW_MS, f"({ms}")
    probes = pipe.execute()
    return [(txn_id, card_id, ms, found)
            for (txn_id, (card_id, ms)), found in zip(items, probes)
            if 1 <= len(found) <= CO_MAX_PROBES]


def report_cashouts(r, producer, matches):
    """Alert on each matching cash-out once. SET NX tells us if we already alerted on it (pipeline 10)."""
    if not matches:
        return
    pipe = r.pipeline(transaction=False)
    for txn_id, _, _, _ in matches:
        pipe.set(f"co_alerted:{txn_id}", 1, nx=True, ex=KEY_TTL)
    is_new = pipe.execute()

    for (txn_id, card_id, ms, probes), new in zip(matches, is_new):
        if not new:
            continue  # alerted on an earlier check
        stats["co_suspected"] += 1
        event_time = to_iso(ms)
        log(f"SUSPECTED test_then_cashout card={card_id} txn={txn_id} "
            f"event_time={event_time} probes={len(probes)}")
        alert = {"round_id": round_state["round_id"], "pattern": "test_then_cashout",
                 "card_id": card_id, "txn_ids": probes + [txn_id], "event_time": event_time}
        write_alert(producer, alert, key=card_id)
        stats["alerts_written"] += 1
    producer.flush()


def detect_cashouts(r, producer, big, tiny):
    """Pattern 3 for one batch. Call after the tiny swipes have been stored (pattern 2 does that)."""
    candidates = find_cashout_candidates(r, big, tiny)
    if candidates:
        report_cashouts(r, producer, find_matches(r, candidates))


def finish_round(r, producer, eos):
    """
    All swipes are processed: emit any final alerts, then write an EOS marker to fraud-alerts.
    The marker lands after every alert (one partition), so the sender knows detection is done.
    Patterns 2 and 3 keep no pending state: every tiny swipe and every cash-out is checked the
    moment it arrives (pattern 3 also rechecks when a late probe arrives), and all late swipes
    arrive before EOS, so nothing is left to flush for them.
    Pattern 1's only pending state is suspects held for a note still being parsed: wait for them
    (at most HOLD_SECS) and decide them first. Later patterns flush their pending checks here too.
    """
    while held_suspects:
        time.sleep(1)
        decide(r, producer, [])
    marker = {"type": "EOS", "round_id": round_state["round_id"],
              "events_received": eos.get("events_received"), "total_events": eos.get("total_events")}
    write_alert(producer, marker, key=None)
    producer.flush()
    log(f"EOS: detection finished, alerts_written={stats['alerts_written']}, marker sent to {ALERTS_TOPIC}")


def process_batch(r, producer, messages):
    """Run one batch of decoded messages through the three detectors (patterns 1, 2 and 3)."""
    swipes, eos = [], None
    for m in messages:
        mtype = m.get("type")
        if mtype == "BOS":
            round_state["round_id"] = m.get("round_id")
            log(f"BOS round_id={m.get('round_id')} sim_date={m.get('sim_date')}")
        elif mtype == "EOS":
            eos = m
            log(f"EOS total_events={m.get('total_events')} events_received={m.get('events_received')}")
        elif mtype == "swipe":
            stats["swipes"] += 1
            m["ms"] = to_ms(m["event_time"])
            swipes.append(m)

    # Dedup once, on every swipe, before splitting by what each pattern needs
    if swipes:
        swipes = drop_duplicates(r, swipes)
    in_person = [s for s in swipes if s.get("channel") == "in_person"]  # pattern 1
    tiny = [s for s in swipes if s["amount"] < TINY_AMOUNT]            # pattern 2: online or in person
    big = [s for s in swipes if is_cashout(s)]                         # pattern 3
    stats["in_person"] += len(in_person)
    stats["tiny"] += len(tiny)
    stats["big"] += len(big)

    if in_person:
        decide(r, producer, find_suspects(r, store_and_find_pairs(r, in_person)))
    elif held_suspects:
        decide(r, producer, [])  # no new swipes, but held suspects may be ready
    if tiny:
        detect_card_testing(r, producer, tiny)  # stores the tiny swipes pattern 3 also needs
    if big or tiny:
        detect_cashouts(r, producer, big, tiny)

    # EOS is handled last, after every swipe in this batch has been checked
    if eos:
        finish_round(r, producer, eos)


# ---------- Main loop ----------

def run_thread(name, target):
    """Run a helper thread (alert sender, note parser). If it crashes, stop the whole consumer."""
    try:
        target()
    except Exception:
        log(traceback.format_exc())
        log(f"FATAL: {name} crashed, exiting")
        os._exit(1)


def make_producer(app):
    """Define the fraud-alerts topic (created on first use) and return a producer."""
    app.topic(
        name=ALERTS_TOPIC,
        value_serializer="json",
        config=TopicConfig(
            num_partitions=1,
            replication_factor=1,  # single broker
            extra_config={"retention.ms": str(ALERTS_RETENTION_MS)},
        ),
    )
    return app.get_producer()


def run():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="fraud-detectors",
        auto_offset_reset="earliest",
    )
    producer = make_producer(app)
    threading.Thread(target=reporter, daemon=True).start()
    threading.Thread(target=run_thread, args=("alert sender", AlertSender(log).run), daemon=True).start()
    threading.Thread(target=run_thread, args=("note parser", NoteParser(log).run), daemon=True).start()
    log(f"consuming {TOPIC_NAME} from {KAFKA_BROKER}")

    with app.get_consumer() as consumer:
        consumer.subscribe([TOPIC_NAME])
        while True:
            # Collect up to BATCH_SIZE messages, or whatever arrives within BATCH_WAIT seconds
            batch, last_msg = [], None
            deadline = time.time() + BATCH_WAIT
            while len(batch) < BATCH_SIZE and time.time() < deadline:
                msg = consumer.poll(0.1)
                if msg is None:
                    continue
                if msg.error() is not None:
                    raise Exception(msg.error())
                try:
                    batch.append(json.loads(msg.value()))
                except json.JSONDecodeError:
                    log(f"skipping bad JSON at offset {msg.offset()}")
                last_msg = msg

            if not batch:
                if held_suspects:
                    decide(r, producer, [])  # stream is quiet; still release held suspects on time
                continue
            try:
                process_batch(r, producer, batch)
            except (redis.RedisError, KeyError, ValueError) as e:
                log(f"batch failed, skipping {len(batch)} messages: {e!r}")
                traceback.print_exc()
            stats["messages"] += len(batch)
            consumer.store_offsets(last_msg)  # commit once per batch, not per message


if __name__ == "__main__":
    run()
