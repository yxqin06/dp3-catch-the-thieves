"""
Alert sender: reads alerts from the fraud-alerts topic and POSTs them to the grader's /alert endpoint.

- Alerts are buffered and sent as one JSON array, at most once every POST_EVERY real seconds.
- One httpx.Client for the whole run; POSTs are retried on timeouts and 5xx (README "Submission" snippet).
- Every reply is logged. 4xx replies are logged and the alerts are dropped; a 429 (5,000-alert cap)
  stops sending for the rest of the run.
- When the detector's EOS marker arrives, the remaining buffer is sent (still respecting POST_EVERY),
  then POST /submit is sent with events_received, and its reply is saved to logs/submit-<round>-<time>.json.

Runs as a thread inside the consumer container, with its own Kafka consumer group.
"""

import json
import os
import time
from datetime import datetime, timezone

import httpx
from quixstreams import Application


KAFKA_BROKER = os.environ["KAFKA_BROKER"]
GRADER_URL = os.environ["GRADER_URL"]
WS_TOKEN = os.environ["WS_TOKEN"]  # never log this
STUDENT_ID = os.environ.get("STUDENT_ID", "")  # optional; the grader identifies you by token

ALERTS_TOPIC = "fraud-alerts"
POST_EVERY = 10   # real seconds between POSTs to /alert
POST_TRIES = 5


class AlertSender:
    def __init__(self, log):
        self.log = log
        self.client = httpx.Client()  # one session for the whole run
        self.client.headers["Authorization"] = f"Bearer {WS_TOKEN}"
        self.buffer = []              # alerts waiting to be sent
        self.last_post = 0.0          # time.time() of the last POST
        self.capped = False           # True after a 429: stop sending
        self.stats = {"read": 0, "posted": 0, "accepted": 0, "duplicates": 0, "dropped": 0}

    # ---------- HTTP ----------

    def post(self, path, body):
        """POST JSON, retrying on connection errors, timeouts and 5xx. Returns the response or None."""
        for i in range(POST_TRIES):
            try:
                r = self.client.post(GRADER_URL + path, json=body, timeout=10)
                if r.status_code < 500:
                    return r                     # 200, or a 4xx to log
                self.log(f"POST {path} got {r.status_code}, retrying")
            except httpx.HTTPError as e:
                self.log(f"POST {path} failed: {e!r}, retrying")
            time.sleep(0.5 * (i + 1))
        self.log(f"POST {path} failed after {POST_TRIES} tries")
        return None

    # ---------- Sending ----------

    def send_buffer(self):
        """Send buffered alerts for one round_id as a single JSON array, and log the reply."""
        if not self.buffer:
            return
        if self.capped:
            self.stats["dropped"] += len(self.buffer)
            self.buffer = []
            return

        # The grader rejects a request with more than one round_id, so send one round at a time
        round_id = self.buffer[0]["round_id"]
        batch = [a for a in self.buffer if a["round_id"] == round_id]
        self.buffer = [a for a in self.buffer if a["round_id"] != round_id]

        r = self.post("/alert", batch)
        self.last_post = time.time()
        if r is None:
            self.stats["dropped"] += len(batch)
            return

        self.log(f"POST /alert alerts={len(batch)} status={r.status_code} reply={r.text.strip()}")
        if r.status_code == 200:
            reply = r.json()
            self.stats["posted"] += len(batch)
            self.stats["accepted"] += reply.get("accepted", 0)
            self.stats["duplicates"] += reply.get("duplicates", 0)
        else:
            self.stats["dropped"] += len(batch)
            if r.status_code == 429:
                self.capped = True
                self.log("WARNING: hit the 5,000-alert limit, no more alerts will be sent this round")

    def send_if_due(self):
        """Send the buffer if POST_EVERY seconds have passed since the last POST."""
        if self.buffer and time.time() - self.last_post >= POST_EVERY:
            self.send_buffer()

    def finish_round(self, eos):
        """Detectors are done: send everything left, waiting out POST_EVERY between POSTs."""
        self.log(f"EOS marker for round {eos.get('round_id')}: sending {len(self.buffer)} remaining alerts")
        while self.buffer:
            wait = POST_EVERY - (time.time() - self.last_post)
            if wait > 0:
                time.sleep(wait)
            self.send_buffer()
        self.log(f"alerts done: {self.summary()}")
        self.submit(eos)

    def submit(self, eos):
        """
        POST /submit once all alerts are sent, and save the reply to its own file in logs/.
        Production allows one /submit: a 409 on a retry means the earlier attempt went through.
        """
        body = {"round_id": eos.get("round_id"), "events_received": eos.get("events_received")}
        if STUDENT_ID:
            body["student_id"] = STUDENT_ID
        self.log(f"POST /submit round_id={body['round_id']} events_received={body['events_received']} "
                 f"(EOS total_events={eos.get('total_events')})")

        r = self.post("/submit", body)
        record = {"request": body, "submitted_at": datetime.now(timezone.utc).isoformat()}
        if r is None:
            record["error"] = f"no response after {POST_TRIES} tries"
        else:
            record["status_code"] = r.status_code
            try:
                record["reply"] = r.json()
            except ValueError:
                record["reply"] = r.text
            self.log(f"POST /submit status={r.status_code} reply={r.text.strip()}")

        path = f"logs/submit-{body['round_id']}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.json"
        with open(path, "w") as f:
            json.dump(record, f, indent=2)
        self.log(f"submit reply saved to {path}")

    def summary(self):
        s = self.stats
        return (f"read={s['read']} posted={s['posted']} accepted={s['accepted']} "
                f"duplicates={s['duplicates']} dropped={s['dropped']} buffered={len(self.buffer)}")

    # ---------- Kafka loop ----------

    def run(self):
        """Consume fraud-alerts forever, buffering alerts and sending them every POST_EVERY seconds."""
        app = Application(
            broker_address=KAFKA_BROKER,
            consumer_group="alert-sender",
            auto_offset_reset="earliest",
        )
        self.log(f"alert sender consuming {ALERTS_TOPIC}, posting to {GRADER_URL}/alert")
        with app.get_consumer() as consumer:
            consumer.subscribe([ALERTS_TOPIC])
            while True:
                msg = consumer.poll(0.5)
                if msg is not None:
                    if msg.error() is not None:
                        raise Exception(msg.error())
                    try:
                        value = json.loads(msg.value())
                    except json.JSONDecodeError:
                        self.log(f"skipping bad JSON on {ALERTS_TOPIC} at offset {msg.offset()}")
                        value = None
                    if value and value.get("type") == "EOS":
                        self.finish_round(value)
                    elif value:
                        self.buffer.append(value)
                        self.stats["read"] += 1
                    consumer.store_offsets(msg)
                self.send_if_due()
