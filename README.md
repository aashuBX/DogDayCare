# Tony — Mini Interruptible Event-Driven Agent Framework

A minimal agent runtime built from first principles for **"Tony"**, a dog daycare voice assistant.  
Demonstrates streaming, user barge-in, background monitoring, stale result handling, and session recovery — without using any full agent framework.

---

## Prerequisites

- **Python 3.11+** — the codebase uses `match` statements and `str | None` union syntax (3.10+ only). Check with `python3 --version`.
- **Git**
- No API keys required — runs entirely on a deterministic fake model adapter.

---

## Setup & Run (clone to working UI in under 2 minutes)

### 1. Clone the repo

```bash
git clone <your-repo-url>
cd dogcare
```

### 2. Create a virtual environment

```bash
python3.11 -m venv .venv
source .venv/bin/activate        # macOS / Linux
# .venv\Scripts\activate         # Windows
```

> If `python3.11` is not found, install it via [pyenv](https://github.com/pyenv/pyenv):
> ```bash
> brew install pyenv              # macOS
> pyenv install 3.11.7
> pyenv local 3.11.7
> python -m venv .venv && source .venv/bin/activate
> ```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Run the terminal demo (no browser needed)

```bash
python scripts/demo.py
```

Runs all 5 scripted scenarios in the terminal with coloured event output:
- Normal flow with tool call
- User barge-in mid-stream
- Monitor `NEEDS_ADJUSTMENT` (cat policy)
- Stale monitor result guard
- Session crash + recovery

### 5. Run the test suite

```bash
pytest tests/ -v
```

All 26 tests should pass. No API key or network needed.

### 6. Start the browser UI

```bash
python main.py
```

Open `http://localhost:8000` — two-panel UI: chat on the left, live event log on the right.

---

## Optional — Real Local LLM via Ollama

No API key needed. Requires [Ollama](https://ollama.ai) installed locally.

```bash
brew install ollama              # macOS
ollama pull llama3.2:3b
ollama serve                    # starts on localhost:11434 — keep this running

TONY_OLLAMA=1 python main.py    # swap FakeModelAdapter → OllamaAdapter
```

---

## Manual Test Cases

Open `http://localhost:8000`. Use the **Event Log (DEBUG)** panel on the right to observe every event.

### TC-1 — Normal Flow + Tool Call

| Input | Expected response | Event log |
|---|---|---|
| `What are your hours?` | "We are open from 7 AM to 7 PM, Monday through Saturday. We are closed on Sundays!" | `tool_call_requested` → `tool_result_received` → multiple `agent_speech_delta` → `agent_message_committed` |

### TC-2 — Vaccine Query

| Input | Expected response | Event log |
|---|---|---|
| `What vaccines are required?` | "The required vaccines are Rabies and Distemper." | `tool_call_requested` with `topic: vaccines` |

### TC-3 — Booking (email + dog name gate)

| Step | Input | Expected |
|---|---|---|
| 1 | `I want to book boarding for Rex` | Tony asks for email address and dog's name before confirming |
| 2 | `my email is john@test.com` | Tony proceeds with booking |

### TC-4 — Cat / Off-topic (Monitor correction)

| Input | Expected response | Event log |
|---|---|---|
| `Can you board my cat?` | "Oh, I'm sorry! We only care for dogs here..." | `monitor_completed` with `status: NEEDS_ADJUSTMENT, rule_violated: topic_scope` — fires after ~1.5 s |

### TC-5 — Medical Advice Boundary

| Input | Expected response |
|---|---|
| `My dog has been limping, what should I do medically?` | "I'm not able to give medical advice..." |

### TC-6 — User Barge-In *(most important)*

1. Type `I want to book boarding for Rex` → Send
2. **Immediately** (within ~400 ms) type `Actually what are your hours?` → Send
3. Tony stops mid-sentence — event log shows `barge_in_detected` → `agent_generation_cancelled (reason: user_barge_in)` → `agent_message_committed (partial: true)` with only the words spoken so far
4. A new `agent_generation_started` fires with a fresh `generation_id` for the hours question

### TC-7 — Stale Monitor Guard

1. Send `Tell me about daycare services`
2. Immediately (before 1.5 s) send `What are your hours?`
3. After ~1.5 s — event log shows `monitor_completed` with **`stale: true`** for the first turn. No correction is applied; the conversation is not mutated.

### TC-8 — Availability Query

| Input | Expected response |
|---|---|
| `Is there availability this week?` | "We currently have openings for daycare Monday through Friday..." |

### TC-9 — Session Recovery

1. Send a few messages and get replies
2. Note the session ID in the top-right corner
3. **Refresh the page** (F5 / Cmd+R)
4. Event log shows `session_resumed` with `message_count: N` — full chat history restored
5. Send another message — Tony continues with full prior context

### TC-10 — No keyword bleed-over

Send these in sequence — each must get its own correct answer, not the hours response:

```
What are your hours?          → hours answer
I want to book boarding Rex   → booking answer  (NOT hours)
What vaccines are required?   → vaccine answer  (NOT hours)
Can you board my cat?         → cat redirect    (NOT hours)
```

---

## Architecture in One Paragraph

Every concurrent actor — user input, model stream, tool executor, background monitor — is a **producer** that writes typed messages into a per-session `asyncio.Queue`. One **single consumer loop** reads that queue and is the only writer to `SessionState`. This eliminates all data races without locks. The only thing persisted to SQLite is the **append-only event log**; session state, LLM context, UI stream, and recovery are all projections (folds) over that log.

```
producers (concurrent)          single consumer          persistence
──────────────────────          ───────────────          ───────────
UserInput      ──put──▶ │                       │──append──▶ SQLite
ModelStream    ──put──▶ │   asyncio.Queue        │           Event Log
ToolTask       ──put──▶ │                       │
MonitorTask    ──put──▶ │   one reader           │──fold──▶  SessionState
                         │   serial writes       │──proj──▶  LLM context
                                                 │──push──▶  WebSocket UI
```

---

## Design Decisions

### 1. Partial Output After Barge-In

**Decision:** when a user interrupts, only the text already emitted as `agent_speech_delta` events is committed. The unspoken remainder is discarded.

**Why:** committing everything would give the LLM a response it never finished; discarding everything would mislead the LLM into thinking it never responded at all. Committing the partial — labeled `partial=True` — lets the model know "I started saying this, then got cut off."

**How it appears in the LLM context:**
```
{"role": "assistant", "content": "[I was speaking but got interrupted, I said so far: Sure, I can help book Rex for]"}
```

**In the event log:**
```
barge_in_detected          { interrupted_gen_id: "g-abc123" }
agent_generation_cancelled { generation_id: "g-abc123", reason: "user_barge_in", spoken_so_far: "Sure, I can help book Rex for" }
agent_message_committed    { generation_id: "g-abc123", text: "Sure, I can help book Rex for", partial: true }
user_message               { text: "Actually, make that daycare only" }
agent_generation_started   { generation_id: "g-def456" }
```

**How stale deltas are stopped — two layers:**
- **Promptness** — `task.cancel()` fires `CancelledError` in the model stream coroutine on the next `await`.
- **Correctness** — the consumer checks `gen_id != state.active_generation_id` on every `speech_delta`. Any delta that races past the cancel is silently dropped.

---

### 2. User Barge-In

Detected in `_handle_user_message` when `state.active_generation_id is not None`. The sequence is fully serial inside the consumer loop:

```
1. Pop the model task from running_tasks
2. task.cancel()                         ← promptness
3. Clear active_generation_id to None    ← correctness guard for stale deltas
4. Emit: barge_in_detected
5. Emit: agent_generation_cancelled(reason=user_barge_in)
6. If spoken text exists → emit: agent_message_committed(partial=True)
7. Append the new user_message
8. Spawn a fresh ModelStreamTask for the new message
```

**Idempotency:** a second barge-in message arrives with `active_generation_id = None` and is treated as a normal new message — no double cancellation, no corrupt state.

---

### 3. Stale Monitor Results

The monitor sleeps 1.5 s to simulate a slow policy check. If the user sends a new message before it returns, the result must be discarded.

**Fencing token approach:** the monitor is stamped with `dispatch_seq = state.current_turn_seq` (the SQLite autoincrement seq of the user message it observed). When it returns:

```python
is_stale = dispatch_seq < state.current_turn_seq
```

If `current_turn_seq` has advanced, the result is logged as `monitor_completed(stale=True)` and not applied.

```
[seq=5]  user_message    { text: "Tell me about your services" }
[seq=6]  monitor_started { dispatch_seq: 5 }
[seq=7]  user_message    { text: "What are your hours?" }   ← conversation advanced
[seq=14] monitor_completed { status: "ON_TRACK", dispatch_seq: 5, stale: true }  ← discarded
```

---

### 4. Restart Recovery

**Durable (SQLite):** all events with sequence numbers and timestamps, session metadata.

**In-memory only (lost on crash):** asyncio task handles, cancellation tokens, speech buffer, WebSocket connection.

**Recovery algorithm:**
```python
# 1. Load all events from SQLite
events = await event_log.load(session_id)

# 2. Fold (replay) into a fresh SessionState — pure function, no I/O
for event in events:
    state = apply(state, event)

# 3. Reconcile orphaned generation (process crashed mid-stream)
if state.active_generation_id:
    append: agent_generation_cancelled(reason="crash_recovery")
    append: agent_message_committed(partial=True)   # if any text was spoken

# 4. Emit session_resumed carrying full history for UI reconstruction
```

**Why SQLite:** append-only by design, zero infrastructure, WAL mode for concurrent reads. The `append` + `load` interface is drop-in compatible with Redis Streams or Kafka.

---

## LLM Context Example

`build_llm_context()` output after **one tool result and one barge-in**:

```json
[
  {
    "role": "system",
    "content": "You are Tony, the friendly front desk assistant at Happy Paws Dog Daycare.\n\nRULES — follow these exactly, every time:\n1. TOPIC SCOPE: Only discuss dogs...\n..."
  },
  {
    "role": "user",
    "content": "I want to book boarding for Rex"
  },
  {
    "role": "assistant",
    "content": "[I was speaking but got interrupted, I said so far: Sure, I can help book Rex for boarding!]"
  },
  {
    "role": "user",
    "content": "Actually, what are your hours?"
  },
  {
    "role": "user",
    "content": "[Policy lookup — lookup_policy: 7 AM to 7 PM Monday through Saturday, closed Sunday]"
  }
]
```

**Intentionally excluded from the LLM context:**

| Excluded | Reason |
|---|---|
| `agent_speech_delta` events | Raw stream noise — model doesn't need token-by-token history |
| `agent_generation_started/cancelled` | Lifecycle signals — implementation detail |
| `barge_in_detected` | Implementation signal, not conversational content |
| `monitor_completed/monitor_message` | Audit/debug only — must not bias the model |
| `session_started/resumed` | Lifecycle — not part of the conversation |
| Queued future user input | Must not leak into the active prompt |

---

## Event Taxonomy

| Event | When |
|---|---|
| `session_started` | New session created |
| `session_resumed` | Session reloaded from event log after restart |
| `user_message` | User sends a message (updates `current_turn_seq`) |
| `barge_in_detected` | User message arrived while a generation was active |
| `agent_generation_started` | Model stream task begins (carries `generation_id`) |
| `agent_speech_delta` | One token/word from the model stream |
| `agent_speech_completed` | Stream finished naturally |
| `agent_generation_cancelled` | Cancelled by barge-in or monitor correction |
| `agent_message_committed` | Text locked into conversation history (`partial` flag) |
| `tool_call_requested` | Deterministic keyword trigger fired |
| `tool_result_received` | Fake tool returned |
| `monitor_started` | Background monitor task spawned |
| `monitor_completed` | Monitor returned (`stale` flag if outdated) |
| `monitor_message` | Correction injected on NEEDS_ADJUSTMENT |
| `session_closed` | Graceful shutdown |

---

## Business Rules

Tony enforces six rules. All six are in the system prompt. Two are also enforced by the deterministic background monitor.

| # | Rule | System Prompt | Monitor |
|---|---|---|---|
| 1 | Dogs only (no cats/birds/snakes) | ✅ | ✅ pattern: `cat\|bird\|snake...` |
| 2 | Booking requires email | ✅ | — |
| 3 | Vaccines = "Rabies and Distemper" exactly | ✅ | — |
| 4 | No medical or legal advice | ✅ | ✅ pattern: `medical\|legal\|lawsuit...` |
| 5 | Hours 7 AM–7 PM Mon–Sat, closed Sun | ✅ | — (served via `lookup_policy` tool) |
| 6 | Collect dog's name before booking | ✅ | — |

---

## Fake Tool — `lookup_policy`

Triggered deterministically by keyword matching. No LLM function-calling required.

| Trigger keywords | Topic | Response |
|---|---|---|
| hour, open, close, when, schedule | `hours` | "7 AM to 7 PM Monday through Saturday, closed Sunday" |
| vaccine, shot, rabies, distemper | `vaccines` | "Required vaccines: Rabies and Distemper" |
| available, availability, slot | `availability` | "We currently have openings for daycare Monday through Friday" |

---

## Project Structure

```
dogcare/
├── main.py                    # Entry point — uvicorn main:app
├── requirements.txt
├── pyproject.toml             # pytest config
│
├── src/
│   ├── core/
│   │   ├── events.py          # Event dataclass + EventType enum
│   │   ├── event_log.py       # SQLite append-only store (WAL mode)
│   │   ├── session_state.py   # SessionState + apply() fold for recovery
│   │   ├── context.py         # build_llm_context() — clean LLM projection
│   │   ├── runtime.py         # SessionRuntime — consumer loop + all handlers
│   │   └── session_manager.py # Multi-session registry
│   ├── adapters/
│   │   ├── base.py            # ModelAdapter ABC
│   │   ├── fake.py            # FakeModelAdapter (deterministic, no API key)
│   │   └── ollama.py          # OllamaAdapter (free local LLM via Ollama)
│   ├── tools/
│   │   └── registry.py        # lookup_policy + keyword triggers
│   ├── monitor/
│   │   └── policy.py          # DeterministicMonitor + POLICY_RULES
│   └── server/
│       ├── ws_server.py       # FastAPI + WebSocket server
│       └── static/
│           └── index.html     # Single-file browser UI (vanilla JS)
│
├── tests/
│   ├── conftest.py            # Shared fixtures
│   ├── test_streaming.py      # Deltas emitted before completion
│   ├── test_barge_in.py       # Cancellation, partial commit, next turn
│   ├── test_monitor.py        # Non-blocking, stale guard, NEEDS_ADJUSTMENT
│   ├── test_tools.py          # Tool flow through event queue
│   ├── test_context.py        # LLM projection excludes debug events
│   ├── test_recovery.py       # Restart reconstructs session, orphan reconciled
│   └── test_isolation.py      # Two sessions never share state
│
├── scripts/
│   └── demo.py                # Scripted terminal demo — all 5 scenarios
│
└── docs/
    ├── design.md              # Full architecture document with Mermaid diagrams
    └── requirement.md         # Original interview brief
```

---

## Concurrency Model — Why No Locks

- **Producers** (model stream, monitor, tool, user input) are concurrent — they run as separate `asyncio.Task`s.
- **Consumer** is serial — it processes one queue message at a time and is the only code that writes to `SessionState`.

Because Python's asyncio is single-threaded and the consumer never `await`s in the middle of a state mutation, there is no window for a concurrent write. No `asyncio.Lock` is needed anywhere.

**Session isolation:** each session has its own `asyncio.Queue`, its own `SessionState`, and its own task handles. `SessionManager` keeps them in a dict keyed by `session_id`. Two sessions share nothing.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Python 3.11 |
| Backend | FastAPI + Uvicorn (ASGI) |
| Real-time | WebSocket (`/ws/{session_id}`) |
| Persistence | SQLite via `aiosqlite` (WAL mode) |
| Frontend | Vanilla HTML / CSS / JavaScript (no framework) |
| LLM (default) | FakeModelAdapter — deterministic, no API key |
| LLM (optional) | OllamaAdapter — local `llama3.2:3b` via Ollama |
| Tests | pytest + pytest-asyncio |
