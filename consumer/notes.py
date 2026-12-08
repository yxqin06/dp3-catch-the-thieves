"""
Note parser: reads cardholder_note messages from the swipes topic and asks an LLM whether each note
explains travel (who, which city, which dates). Results go to Redis for the impossible-travel detector.

- Runs as a thread inside the consumer container, with its own Kafka consumer group ("note-parser").
- Calls NVIDIA's OpenAI-compatible chat endpoint with httpx (request shape from ds3022
  09_llm/nvidia-endpoint.py), model nvidia/nemotron-3.5-super-vl-120b-a12b, temperature 0,
  reasoning ("thinking") turned off so the reply is just the JSON.
- One call per note, never per swipe. Calls are spaced MIN_CALL_GAP seconds apart (limit: 40/min).
- A malformed reply or failed call is retried once, then the note is skipped.
- Every note and its parsed result is appended to logs/notes-<timestamp>.jsonl.

Redis keys written:
  note_pending:{card_id}   set while this card's note is being parsed (detector holds alerts)
  notes:{card_id}          list of JSON travel notes: {"note_id", "city", "start", "end"}
  geo:{card_id}            the note's city is added as member "note:{note_id}", so the detector
                           can GEODIST it against the card's swipes
"""

import json
import os
import re
import time
from datetime import datetime, timedelta

import httpx
import redis
from quixstreams import Application


KAFKA_BROKER = os.environ["KAFKA_BROKER"]
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
NVIDIA_API_KEY = os.environ.get("NVIDIA_API_KEY", "")  # never log this

LLM_URL = "https://integrate.api.nvidia.com/v1/chat/completions"
LLM_MODEL = "nvidia/nemotron-3.5-super-vl-120b-a12b"  # README models (llama-3.3 etc.) are retired
TOPIC_NAME = "swipes"
MIN_CALL_GAP = 1.5      # real seconds between LLM calls (40/min limit = 1 per 1.5 s)
LLM_TRIES = 2           # first try + one retry
PENDING_TTL = 60        # real seconds; backstop so a crash can't leave a card "pending" forever
KEY_TTL = 30 * 60       # real seconds, same as the detector's keys

NOTES_LOG = f"logs/notes-{datetime.now().strftime('%Y%m%d-%H%M%S')}.jsonl"

SYSTEM_PROMPT = (
    "You read short notes that credit card holders send to their bank. "
    "Decide whether the note says the card will be used in a specific city on specific dates "
    "(by the cardholder or by someone else, such as a spouse, child or business partner). "
    "Reply with one JSON object and nothing else."
)

CALENDAR_DAYS = 8  # today plus the next 7 days, enough for any "through Sunday" or "back Friday"

USER_PROMPT = """The note was posted at {event_time} UTC. That day is a {weekday}, {date}.
Resolve relative dates ("today", "through Sunday", "next week") from that day. Dates without a
year are in {year}.

Calendar (use it to turn a weekday name into a date; never work out weekdays yourself):
{calendar}

Note: "{text}"

Reply with exactly this JSON shape:
{{"is_travel": true or false, "city": "City name" or null, "lat": number or null, "lon": number or null,
  "start": "YYYY-MM-DD" or null, "end": "YYYY-MM-DD" or null}}

lat/lon are the approximate coordinates of the city. If the note gives only one date, use it for
both start and end. If the note is not about the card being used in another city, set is_travel to
false and everything else to null."""


def make_calendar(day):
    """List CALENDAR_DAYS days starting at day, one per line, e.g. 'Tue 2037-08-18 (today)'."""
    lines = []
    for i in range(CALENDAR_DAYS):
        d = day + timedelta(days=i)
        lines.append(f"{d.strftime('%a %Y-%m-%d')}{' (today)' if i == 0 else ''}")
    return "\n".join(lines)


class NoteParser:
    def __init__(self, log):
        self.log = log
        self.r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        self.client = httpx.Client()  # one session for the whole run
        self.client.headers["Authorization"] = f"Bearer {NVIDIA_API_KEY}"
        self.last_call = 0.0

    # ---------- LLM ----------

    def ask_llm(self, note):
        """One chat completion call. Returns the reply text, or raises on HTTP errors."""
        wait = MIN_CALL_GAP - (time.time() - self.last_call)
        if wait > 0:
            time.sleep(wait)
        day = datetime.fromisoformat(note["event_time"])
        prompt = USER_PROMPT.format(event_time=note["event_time"], weekday=day.strftime("%A"),
                                    date=day.strftime("%Y-%m-%d"), year=day.year,
                                    calendar=make_calendar(day), text=note["text"])
        body = {
            "model": LLM_MODEL,
            "messages": [{"role": "system", "content": SYSTEM_PROMPT},
                         {"role": "user", "content": prompt}],
            "temperature": 0,
            "max_tokens": 512,
            # NVIDIA-specific: no reasoning tokens. With reasoning on, the token budget can run out
            # before the answer and the reply's content comes back empty.
            "chat_template_kwargs": {"enable_thinking": False},
        }
        self.last_call = time.time()
        r = self.client.post(LLM_URL, json=body, timeout=30)
        r.raise_for_status()
        return r.json()["choices"][0]["message"]["content"] or ""

    @staticmethod
    def validate(reply_text):
        """Pull the JSON object out of the reply and check its fields. Returns a dict or raises ValueError."""
        match = re.search(r"\{.*\}", reply_text, re.DOTALL)  # tolerate text or ``` fences around the JSON
        if not match:
            raise ValueError("no JSON object in reply")
        parsed = json.loads(match.group(0))
        if not isinstance(parsed.get("is_travel"), bool):
            raise ValueError("is_travel missing or not a boolean")
        if not parsed["is_travel"]:
            return {"is_travel": False}

        city, lat, lon = parsed.get("city"), parsed.get("lat"), parsed.get("lon")
        if not isinstance(city, str) or not city:
            raise ValueError("city missing")
        if not isinstance(lat, (int, float)) or not -90 <= lat <= 90:
            raise ValueError("bad lat")
        if not isinstance(lon, (int, float)) or not -180 <= lon <= 180:
            raise ValueError("bad lon")
        start = datetime.strptime(parsed.get("start") or "", "%Y-%m-%d").date()
        end = datetime.strptime(parsed.get("end") or parsed["start"], "%Y-%m-%d").date()
        if end < start:
            start, end = end, start
        return {"is_travel": True, "city": city, "lat": float(lat), "lon": float(lon),
                "start": start.isoformat(), "end": end.isoformat()}

    def parse(self, note):
        """Ask the LLM, retrying once on a failed call or malformed reply. Returns (result, error)."""
        error = None
        for _ in range(LLM_TRIES):
            try:
                return self.validate(self.ask_llm(note)), None
            except httpx.HTTPStatusError as e:
                error = f"HTTP {e.response.status_code}"
                if e.response.status_code == 429:
                    time.sleep(5)  # rate limited: back off before the retry
            except (httpx.HTTPError, ValueError, KeyError, json.JSONDecodeError) as e:
                error = repr(e)
        return None, error

    # ---------- Redis ----------

    def store(self, note, result):
        """Save a travel note for the detector: dates in notes:{card}, city position in geo:{card}."""
        card = note["card_id"]
        entry = {"note_id": note["note_id"], "city": result["city"],
                 "start": result["start"], "end": result["end"]}
        pipe = self.r.pipeline(transaction=False)
        pipe.rpush(f"notes:{card}", json.dumps(entry))
        pipe.expire(f"notes:{card}", KEY_TTL)
        pipe.geoadd(f"geo:{card}", [result["lon"], result["lat"], f"note:{note['note_id']}"])
        pipe.expire(f"geo:{card}", KEY_TTL)
        pipe.execute()

    # ---------- Per note ----------

    def handle(self, note):
        """Parse one note while its card is marked pending, store the result, and log it."""
        card = note["card_id"]
        self.r.set(f"note_pending:{card}", 1, ex=PENDING_TTL)
        started = time.time()
        try:
            result, error = self.parse(note)
            if result and result["is_travel"]:
                self.store(note, result)
        finally:
            self.r.delete(f"note_pending:{card}")

        record = {"note_id": note.get("note_id"), "card_id": card, "event_time": note.get("event_time"),
                  "text": note.get("text"), "model": LLM_MODEL, "secs": round(time.time() - started, 2),
                  "result": result, "error": error}
        with open(NOTES_LOG, "a") as f:
            f.write(json.dumps(record) + "\n")
        if error:
            self.log(f"NOTE {note.get('note_id')} card={card} skipped: {error}")
        elif result["is_travel"]:
            self.log(f"NOTE {note.get('note_id')} card={card} travel city={result['city']} "
                     f"{result['start']}..{result['end']}")
        else:
            self.log(f"NOTE {note.get('note_id')} card={card} not travel")

    # ---------- Kafka loop ----------

    def run(self):
        """Consume the swipes topic forever, handling only cardholder notes."""
        if not NVIDIA_API_KEY:
            self.log("NVIDIA_API_KEY not set: note parser disabled, shared cards will not be excused")
            return
        app = Application(
            broker_address=KAFKA_BROKER,
            consumer_group="note-parser",
            auto_offset_reset="earliest",
        )
        self.log(f"note parser consuming {TOPIC_NAME}, model {LLM_MODEL}, log {NOTES_LOG}")
        with app.get_consumer() as consumer:
            consumer.subscribe([TOPIC_NAME])
            while True:
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error() is not None:
                    raise Exception(msg.error())
                raw = msg.value()
                # Cheap byte check first: about 90 of ~200,000 messages are notes
                if b"cardholder_note" in raw:
                    try:
                        note = json.loads(raw)
                    except json.JSONDecodeError:
                        note = None
                    if note and note.get("type") == "cardholder_note":
                        self.handle(note)
                consumer.store_offsets(msg)
