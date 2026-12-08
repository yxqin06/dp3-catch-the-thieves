# Build Notes: Cardholder Notes And The LLM (Pattern 1)

## Scope

- `consumer/notes.py` (new): a `NoteParser` thread that reads `cardholder_note` messages and asks an LLM for the travel city and dates.
- `consumer/main.py`: before alerting on a fast pair, the detector checks the card's parsed notes. It skips pairs a note explains and holds suspects whose card has a note still being parsed.
- `docker-compose.yml`: no change. It already passes `NVIDIA_API_KEY: ${NVIDIA_API_KEY:-}` to the consumer.

## References

- `ds3022/09_llm/nvidia-endpoint.py` supplies the request shape, the `chat_template_kwargs` setting that turns off reasoning, and the base URL. Two differences:
  - It uses the `openai` package; this uses `httpx`, which is already a dependency.
  - It reads `NVIDIA_KEY`; this reads `NVIDIA_API_KEY`, the name the README and compose use.
- README section "Cardholder notes and the LLM": one call per note, JSON reply, temperature 0, 100 km match radius, 40 requests/min limit.

## Model

- **`nvidia/nemotron-3.5-super-vl-120b-a12b`**, temperature 0, `max_tokens` 512, reasoning off (`"chat_template_kwargs": {"enable_thinking": false}`).
- The models the README recommends are retired. `meta/llama-3.3-70b-instruct`, `qwen/qwen3-next-80b-a3b-instruct` and `meta/llama-3.1-8b-instruct` all return HTTP 410; llama-3.3 reached end of life on 2026-08-26.
- Three sample notes were compared (Phoenix "today through Friday", Boston "01/06-01/12", and a credit-limit request):

| Model | Result |
|---|---|
| `nvidia/nemotron-3.5-super-vl-120b-a12b` | all 3 correct, ~0.6 s each |
| `nvidia/nemotron-3.5-lightning-30b-a3b` | got "through Friday" wrong (01-10, should be 01-11) |
| `mistralai/mistral-large-4-1t-a52b` | 22–60 s, 2 of 3 timed out |
| `nvidia/llama-3.1-nemotron-safety-guard-8b-v3` | a safety classifier: returns only `{"User Safety": "safe", ...}` |

- With reasoning on, the 200-token budget ran out before the answer and the reply's `content` came back empty.

## Flow

1. `NoteParser` (consumer group `note-parser`) reads `swipes`. It checks the raw bytes for `cardholder_note` before calling `json.loads`, because only about 90 of roughly 200,000 messages are notes.
2. While the call runs, it sets `note_pending:{card_id}` (60 s TTL as a backstop).
3. It calls the LLM with the note's `event_time`, weekday and year, so the model can resolve "today", "through Sunday" or a date without a year.
4. It checks the reply: `is_travel` must be a boolean, the city must be present, lat/lon must be in range, and start/end must be valid dates (swapped if reversed). If a call fails or the reply is malformed, it retries once; after that the note is skipped and the error logged. On a 429 it waits 5 s before the retry. Calls are spaced at least 1.5 s apart.
5. For a travel note it stores `{"note_id", "city", "start", "end"}` in `notes:{card_id}` and adds the city to `geo:{card_id}` as member `note:{note_id}`, then deletes the pending flag.
6. Every note, its result, the model and the time taken are appended to `logs/notes-<timestamp>.jsonl`. A short `NOTE ...` line goes into the consumer log.
7. Detector: a suspect is **excused** if *either* swipe of the fast pair is within 100 km of the note's city (`GEODIST geo:{card} note:{id} txn km`) and that swipe's UTC date falls within the note's dates. Either swipe counts because the return leg (remote → home) has its later swipe at home. An excused suspect is logged as `EXCUSED ...` and is not recorded as an alert, so it doesn't trigger the 2-hour suppression.
8. **Pending:** if the card's note is still being parsed, the suspect is held for up to 10 real seconds and rechecked on every batch, including idle polls. After 10 s it is decided with whatever notes exist.
9. At `EOS`, the detector waits for held suspects to be decided before it writes the `EOS` marker.

## Design Questions And Decisions

| # | Question | Options | Decision |
|---|---|---|---|
| 1 | How notes reach the parser | (a) its own Kafka consumer group on `swipes` vs. (b) an in-memory queue from the detector | **(a)**, the same shape as the alert sender |
| 2 | An alert on a card whose note is still being parsed | (a) alert anyway vs. (b) hold up to ~10 real seconds | **(b) hold, `HOLD_SECS = 10`** |
| 3 | City coordinates | model's lat/lon vs. a lookup table | **Model's lat/lon** |
| 4 | Logging | main log only vs. a separate file | **Separate `logs/notes-<timestamp>.jsonl`**, plus one line per note in the consumer log |
| 5 | Build notes | — | **This file** |
| 6 | Model | see the table above | **`nvidia/nemotron-3.5-super-vl-120b-a12b`, reasoning off, `max_tokens` 512** |

## Metrics

The 10-second consumer line now also shows `excused` (suspects explained by a note) and `held` (suspects currently waiting on a note).

## Known Limits

- Held suspects are kept in memory (`held_suspects`) for at most 10 s, not in Redis. A crash in that window loses them.
- The parser handles one note at a time. If two notes arrive back to back, the second card isn't marked pending until the first call finishes (about 1–2 s).
- If `NVIDIA_API_KEY` is empty, the parser logs a warning and stops. No cards are excused, and everything else runs as before.
- The model's city coordinates are approximate. A swipe in a suburb more than 100 km from the city's center won't match.
- The model has been checked on only three sample notes. Review `logs/notes-*.jsonl` after a practice round.
