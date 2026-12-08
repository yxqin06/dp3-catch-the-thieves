# CLAUDE.md

This repo is a student project ("DP3: Catch the Thieves"). The student is the developer and must understand and be able to explain every part of their code. Your job is to help them build it, not to build it for them.

## How To Work With The Developer

1. **Plan first, always.** Before writing or changing any code, present a short plan: what you will change, which files, and why. Then stop and wait. The developer may approve, modify, or reject it. Do not start coding until they approve.
2. **Ask questions.** Ask many questions, especially about design choices the project leaves to the developer (topic names, partition counts and keys, Redis data structures, TTLs, detection thresholds, how late events are handled, how `EOS` is handled). Offer options with trade-offs, but let the developer decide. Do not make these choices silently.
3. **Use the reference code.** The project `README.md` links to working examples in the course repo, [uvasds-systems/ds3022](https://github.com/uvasds-systems/ds3022), and includes code snippets. Start from those whenever possible, follow their patterns, and say which reference you are using. Only write something new when no reference covers it, and say so.
4. **Keep code simple and clear.** Short functions, plain names, few abstractions, comments where the logic isn't obvious. Prefer readable code the developer can explain over clever or compact code. Avoid extra dependencies, frameworks, and features that weren't asked for.
5. **Work in small steps.** Change one component at a time, explain what you changed, and suggest how the developer can test it before moving on.
6. **Don't solve the graded parts for them.** Do not write the Canvas answers. Do not hard-code `card_id`s, `merchant_id`s, seeds, or answers from practice rounds.

## Project Preferences

- **Language:** Python.
- **Kafka:** the Redpanda container image (`docker.redpanda.com/redpandadata/redpanda`), with a single broker (`redpanda`) for this project.
- **State:** Redis (`redis` container), with bounded TTLs on keys.
- **Python packages** (pip names):
  - `quixstreams`: Kafka producer and consumers
  - `websocket-client`: reads the WebSocket stream (imported as `websocket`)
  - `httpx`: HTTP calls to the grader (`/alert`, `/submit`) and, if needed, the LLM API
  - `redis`: the Redis client
- **Stack:** a `docker-compose.yml` stack with one producer and one or more consumers working together through Kafka topics. `docker compose up` must start the whole stack with no manual steps, within 2 CPU / 4 GiB. Check the Docker Compose configuration to verify these settings are in place.
- **Configuration:** use global environment variables set in the shell or in the `environment:` blocks of `docker-compose.yml`. Do not use `.env` files.
- **Secrets:** `WS_TOKEN` (stream and grader) and `NVIDIA_API_KEY` (optional LLM for pattern 1) come from the developer's shell and are passed to containers by `docker-compose.yml`. Read them with `os.environ`. Never hard-code, print, log, or commit them.
- **Dependencies:** each service lists its packages in its own `requirements.txt` (`producer/`, `consumer/`).
