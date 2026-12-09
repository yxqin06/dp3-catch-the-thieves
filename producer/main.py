"""
Producer: reads one round from the WebSocket stream and writes every message to Kafka.

Two threads, joined by an unbounded queue (pattern from ds3022 06_kafka/throughput/backpressure-threaded.py):
- reader (main thread): receives from the WebSocket and puts each raw message on the queue. It does
  nothing else, so a slow Kafka write can never stall the socket. The queue has no size limit, so
  nothing is ever dropped (a full round is ~200k small messages, well under 100 MB).
- writer (background thread): takes messages off the queue and produces them to Kafka
  (produce/topic setup adapted from ds3022 06_kafka/bluesky/bluesky-producer.py).

Reconnects immediately on a drop (no cursor: the stream cannot replay, so every second offline is lost data).
Exits after EOS once every message has been delivered to Kafka.
"""

import json
import os
import queue
import threading
import time
import traceback
from datetime import datetime

import websocket
from quixstreams import Application
from quixstreams.models import TopicConfig

KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
URL = f"{os.environ['WS_HOST']}/{os.environ['WS_ENDPOINT']}?token={os.environ['WS_TOKEN']}"

TOPIC_NAME = "swipes"
NUM_PARTITIONS = 1                       # one partition is enough if a single consumer keeps up
TOPIC_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour: longer than a round, short enough to stay small
WAIT_TIMEOUT = 120    # seconds of silence allowed before BOS (rounds can be up to 20 minutes away)
ROUND_TIMEOUT = 5     # seconds of silence allowed during a round (the stream sends 40+ msgs/sec).
                      # Kept short: a dead connection is only noticed after this long, and the
                      # stream cannot replay, so everything sent in the meantime is lost.
REPORT_EVERY = 10     # seconds between metrics log lines

inbox = queue.Queue()  # unbounded on purpose: never drop a message

# Running totals, shared by both threads (each counter has a single writer, so no lock is needed)
stats = {"received": 0, "produced": 0, "delivered": 0, "failed": 0}


# One log file per run, e.g. logs/producer-practice-20261204-142000.log (./logs on the host, see docker-compose.yml)
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/producer-{os.environ['WS_ENDPOINT']}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [producer] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


# ---------- Kafka writer ----------

def make_producer():
    """Create the quixstreams app, the swipes topic and a producer."""
    app = Application(
        broker_address=KAFKA_BROKER,
        producer_extra_config={
            "enable.idempotence": True,  # broker-side retries can't duplicate or reorder messages
            "linger.ms": 5,              # batch for up to 5 ms for throughput
        },
    )
    topic = app.topic(
        name=TOPIC_NAME,
        value_serializer="json",
        config=TopicConfig(
            num_partitions=NUM_PARTITIONS,
            replication_factor=1,  # single broker
            extra_config={"retention.ms": str(TOPIC_RETENTION_MS)},
        ),
    )
    return app.get_producer(), topic


def on_delivery(err, msg):
    """Called by Kafka for every produced message once it is stored (or has failed)."""
    if err is None:
        stats["delivered"] += 1
    else:
        stats["failed"] += 1
        log(f"DELIVERY FAILED: {err}")


def writer():
    """Run the Kafka writer. If it crashes, stop the whole producer (fail fast)."""
    try:
        write_to_kafka()
    except Exception:
        # Without this, the reader would keep filling the queue while nothing reaches Kafka.
        log(traceback.format_exc())
        log("FATAL: Kafka writer crashed, exiting so the failure is visible")
        os._exit(1)  # ends the process from this thread, even while the reader is blocked in recv()


def write_to_kafka():
    """Move messages from the queue to Kafka. On EOS, flush everything and stop."""
    producer, topic = make_producer()
    while True:
        raw = inbox.get()
        msg = json.loads(raw)

        if msg["type"] == "EOS":
            # Record what this producer received so the submitter can report events_received
            msg["events_received"] = stats["received"]

        producer.produce(
            topic=topic.name,
            key=msg.get("card_id"),  # swipes and notes keyed by card; BOS/EOS have no key
            value=raw if msg["type"] != "EOS" else json.dumps(msg),
            on_delivery=on_delivery,
            # No Kafka timestamp: event_time is in a future year and Redpanda rejects future timestamps.
            # Consumers read event_time from the message value instead.
        )
        stats["produced"] += 1

        if msg["type"] == "EOS":
            remaining = producer.flush(timeout=30)
            log(f"EOS: flushed to Kafka, {remaining} undelivered, {stats['failed']} failed")
            return


# ---------- Metrics ----------

def reporter():
    """Log running totals every REPORT_EVERY seconds (needed for the Canvas Part B answers)."""
    while True:
        time.sleep(REPORT_EVERY)
        log(f"received={stats['received']} produced={stats['produced']} "
            f"delivered={stats['delivered']} failed={stats['failed']} queued={inbox.qsize()}")


# ---------- WebSocket reader ----------

def close_quietly(ws):
    """
    Close a socket we are done with. timeout=0 closes at once instead of waiting for a dead server.
    Without this the old connection can stay open next to the new one, and in the logs the rounds
    where BOS was missed all followed a timeout (a half-dead old connection).
    """
    try:
        if ws is not None:
            ws.close(timeout=0)
    except Exception:
        pass  # already dead, nothing to clean up


def make_bos_from_hello(hello):
    """
    Build a stand-in BOS from a HELLO, for when we rejoin a round whose real BOS we missed.
    The consumer only needs round_id from it (alerts must carry it). BOS is sent once per round
    and is never replayed, but the HELLO we get on rejoining names the round.
    """
    return json.dumps({"type": "BOS", "round_id": hello["round_id"], "venue_events": [],
                       "synthetic": True})


def read_stream():
    """Put every message from BOS through EOS on the queue, reconnecting immediately on a drop."""
    in_round = False
    bos_round = None  # round_id of the last BOS we put on the queue (real or stand-in)
    ws = None
    while True:
        try:
            ws = websocket.create_connection(URL, timeout=10)
            log("connected")
            while True:
                ws.settimeout(ROUND_TIMEOUT if in_round else WAIT_TIMEOUT)
                raw = ws.recv()
                if not raw:
                    # recv() returns "" when the server closes the connection
                    raise websocket.WebSocketConnectionClosedException("closed by server")
                msg = json.loads(raw)
                msg_type = msg["type"]

                if msg_type == "HELLO":
                    log(f"HELLO {raw}")  # not data: don't write it to Kafka
                    # "streaming" = we rejoined a round in progress; anything else ("waiting",
                    # "preparing") means no round is running, so allow the long silence again.
                    in_round = msg.get("status") == "streaming"
                    # Rejoined a round whose BOS we never saw: write a stand-in BOS so the consumer
                    # knows the round_id. The data from before this point is lost; this only saves
                    # the alerts from being rejected for a missing round_id.
                    if in_round and msg.get("round_id") and msg["round_id"] != bos_round:
                        bos_round = msg["round_id"]
                        inbox.put(make_bos_from_hello(msg))
                        stats["received"] = 0
                        log(f"BOS missed: wrote a stand-in BOS for round {bos_round} from HELLO")
                    continue

                inbox.put(raw)
                if msg_type in ("swipe", "cardholder_note"):
                    stats["received"] += 1
                elif msg_type == "BOS":
                    in_round = True
                    bos_round = msg.get("round_id")
                    # events_received must count this round only. If a previous round's EOS was
                    # missed, this producer is still running and the old count would carry over.
                    stats["received"] = 0
                    log("BOS: round started")
                elif msg_type == "EOS":
                    log(f"EOS {raw}")
                    ws.close()
                    return

        except websocket.WebSocketBadStatusException as e:
            close_quietly(ws)
            ws = None
            if e.status_code in (401, 403):
                raise  # bad token, production run used, or production closed: stop
            log(f"refused ({e.status_code}), retrying")  # 409 or 503
            time.sleep(0.5)
        except (OSError, websocket.WebSocketException) as e:
            # Covers drops and timeouts. Retry right away: data sent while we're offline is lost.
            close_quietly(ws)  # make sure the server sees the old connection as gone
            ws = None
            log(f"connection lost ({type(e).__name__}: {e}), reconnecting")
            time.sleep(0.2)  # brief pause so a down server doesn't cause a tight retry loop


def main():
    writer_thread = threading.Thread(target=writer, daemon=True)
    writer_thread.start()
    threading.Thread(target=reporter, daemon=True).start()

    read_stream()
    writer_thread.join()  # wait until the writer has flushed EOS to Kafka

    log(f"done: received={stats['received']} produced={stats['produced']} delivered={stats['delivered']} failed={stats['failed']}")


if __name__ == "__main__":
    main()
