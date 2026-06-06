# Tony — Mini Interruptible Event-Driven Agent Framework
## Implementation Design Document

> **"Tony"** — Dog Daycare Voice Assistant  
> Runtime semantics: streaming · barge-in · cancellation · background monitoring · session recovery  
> Stack: Python 3.11+ · asyncio · FastAPI · WebSocket · SQLite · Ollama (fake adapter fallback)

---

## Table of Contents

1. [Design Philosophy](#1-design-philosophy)
2. [Redesigned Architecture Diagram](#2-redesigned-architecture-diagram)
3. [Component Breakdown](#3-component-breakdown)
4. [Event Taxonomy](#4-event-taxonomy)
5. [Data Models](#5-data-models)
6. [Concurrency Model](#6-concurrency-model)
7. [Barge-In and Cancellation](#7-barge-in-and-cancellation)
8. [Background Monitor](#8-background-monitor)
9. [Context Engineering](#9-context-engineering)
10. [Session Persistence and Recovery](#10-session-persistence-and-recovery)
11. [WebSocket Interface and UI](#11-websocket-interface-and-ui)
12. [Model Adapters](#12-model-adapters)
13. [Business Rules and Fake Tool](#13-business-rules-and-fake-tool)
14. [Project Structure](#14-project-structure)
15. [Implementation Phases](#15-implementation-phases)
16. [Test Plan](#16-test-plan)
17. [LLM Context Example](#17-llm-context-example)
18. [Design Decisions](#18-design-decisions)

---

## 1. Design Philosophy

The requirement is **not** about building a chatbot. It is about building the **runtime beneath the chatbot** — the machinery that makes streaming, interruption, concurrent monitoring, and crash recovery correct by construction.

Three principles drive every decision:

### Principle 1 — Event Queue is the Only Coordination Boundary

All concurrent actors (user input, model stream, tool executor, background monitor) are **producers**. They write events into a per-session asyncio queue. One **single consumer** reads that queue and applies events to session state. This means:

- No locks on session state (single writer)
- No race conditions between streaming and barge-in
- No possibility of the monitor corrupting a newer conversation state

### Principle 2 — Durable Events are the Source of Truth

Session state is never stored directly. Only the **append-only event log** (SQLite) is durable. All derived state — chat history, active generation, monitor status, UI stream — is a **fold (reduce) over the event log**. On restart, replay the log and the session is reconstructed exactly.

```
session_state = fold(initial_state, event_log)
```

### Principle 3 — Two Projections, One Source

The LLM sees a **clean projection** (user/assistant/tool, last-N, no debug noise).  
The UI sees a **raw projection** (every delta, every monitor event, every lifecycle signal).  
Both are derived from the same event log. They cannot drift from each other.

---

## 2. Redesigned Architecture Diagram

### 2.1 System Overview

```mermaid
graph TB
    subgraph UI["Browser UI (WebSocket client)"]
        Actor([User]) -->|types message| WS_CLIENT[WebSocket Client]
        WS_CLIENT -->|speech deltas, events| DISPLAY[Stream Display]
    end

    subgraph SERVER["FastAPI WebSocket Server"]
        WS_SERVER[WebSocket Handler]
    end

    subgraph RUNTIME["Session Runtime (one per session)"]
        direction TB

        subgraph PRODUCERS["Concurrent Producers"]
            P1[User Input Producer]
            P2[Model Stream Task]
            P3[Tool Executor Task]
            P4[Background Monitor Task]
        end

        EQ[/"Event Queue\n(asyncio.Queue)"\]

        subgraph CONSUMER["Single-Writer Consumer Loop"]
            REDUCER[Event Reducer / Fold]
            SS[Session State\nactive_generation_id\ncommitted_messages\nmonitor_fence\ncurrent_turn_seq]
        end

        subgraph PERSISTENCE["Persistence Layer"]
            EL[(SQLite\nEvent Log\nAppend-only)]
        end

        subgraph PROJECTIONS["Derived Projections"]
            LLM_CTX[LLM Context\nclean · intentional]
            DEBUG_CTX[UI / Debug Stream\nraw deltas · monitor]
        end
    end

    WS_CLIENT -->|user_message| WS_SERVER
    WS_SERVER --> P1
    P1 --> EQ
    P2 --> EQ
    P3 --> EQ
    P4 --> EQ
    EQ --> REDUCER
    REDUCER --> SS
    REDUCER --> EL
    SS --> LLM_CTX
    SS --> DEBUG_CTX
    DEBUG_CTX -->|stream events| WS_SERVER
    WS_SERVER -->|push| WS_CLIENT
    LLM_CTX --> P2
```

---

### 2.2 Per-Session Runtime (Detailed)

```mermaid
graph LR
    subgraph SESSION["Session Runtime"]
        direction TB

        EQ[/"asyncio.Queue\n(event queue)"\]

        LOOP["Consumer Loop\nreads one event at a time\nno concurrency on state"]

        STATE["SessionState\n──────────────\nsession_id\nactive_gen_id\ncommitted_messages[]\ncurrent_turn_seq\nmonitor_fence_seq\nstatus"]

        LOG[("SQLite\nEvent Log\nseq | session | type | payload | ts")]

        LLM["LLM Context\nProjection\n(clean)"]
        UI["UI/Debug\nProjection\n(raw)"]

        EQ -->|one event at a time| LOOP
        LOOP -->|mutate| STATE
        LOOP -->|append| LOG
        STATE -->|fold| LLM
        STATE -->|fold| UI
    end

    subgraph TASKS["Concurrent Producers (asyncio Tasks)"]
        T1["ModelStreamTask\n(gen_id=g1)\nyields speech_delta events"]
        T2["ToolTask\n(lookup_policy)\nyields tool_result event"]
        T3["MonitorTask\n(dispatch_seq=N)\nyields monitor_completed event"]
        T4["UserInputProducer\n(WebSocket receive)"]
    end

    T1 -->|put| EQ
    T2 -->|put| EQ
    T3 -->|put| EQ
    T4 -->|put| EQ
```

---

### 2.3 Normal Turn Flow (Sequence)

```mermaid
sequenceDiagram
    participant U as User (WebSocket)
    participant Q as Event Queue
    participant C as Consumer Loop
    participant M as Model Stream Task
    participant T as Tool Task
    participant MON as Monitor Task
    participant DB as SQLite Log

    U->>Q: user_message("What are your hours?")
    Q->>C: dequeue
    C->>DB: append user_message(seq=1)
    C->>T: spawn ToolTask(lookup_policy, hours)
    T->>Q: tool_call_requested
    Q->>C: dequeue
    C->>DB: append tool_call_requested(seq=2)
    T->>Q: tool_result_received(7AM-7PM...)
    Q->>C: dequeue
    C->>DB: append tool_result_received(seq=3)
    C->>M: spawn ModelStreamTask(gen_id=g1, context)
    Q->>C: agent_generation_started(g1)
    C->>DB: append agent_generation_started(seq=4)
    C->>MON: spawn MonitorTask(dispatch_seq=4)
    loop streaming deltas
        M->>Q: agent_speech_delta(g1, "We are open")
        Q->>C: dequeue
        C->>DB: append speech_delta(seq=5..N)
        C-->>U: push speech_delta to WebSocket
    end
    M->>Q: agent_speech_completed(g1)
    Q->>C: dequeue
    C->>DB: append speech_completed(seq=N+1)
    C->>DB: append agent_message_committed(seq=N+2)
    MON->>Q: monitor_completed(ON_TRACK, dispatch_seq=4)
    Q->>C: dequeue
    Note over C: current_turn_seq=4 == dispatch_seq=4 → still valid
    C->>DB: append monitor_completed(ON_TRACK)
    C-->>U: push monitor_completed to WebSocket
```

---

### 2.4 Barge-In Flow (Sequence)

```mermaid
sequenceDiagram
    participant U as User (WebSocket)
    participant Q as Event Queue
    participant C as Consumer Loop
    participant M1 as ModelStreamTask(g1)
    participant M2 as ModelStreamTask(g2)
    participant DB as SQLite Log

    U->>Q: user_message("Book boarding for Rex")
    Q->>C: dequeue
    C->>M1: spawn ModelStreamTask(gen_id=g1)
    M1->>Q: agent_speech_delta(g1, "Sure, I can help book Rex...")
    C-->>U: push delta

    Note over U: 400ms later — user barges in
    U->>Q: user_message("Actually, daycare only")

    Note over Q: g1 deltas still arriving concurrently
    M1->>Q: agent_speech_delta(g1, "...for boarding")

    Q->>C: dequeue user_message (FIFO order)
    Note over C: active_gen_id = g1 → barge-in detected
    C->>DB: append barge_in_detected(g1, seq=N)
    C->>M1: task.cancel()  ← cooperative cancellation
    C->>DB: append agent_generation_cancelled(g1, reason=user_barge_in)
    C->>DB: append agent_message_committed(partial="Sure, I can help book Rex...")
    C->>DB: append user_message("Actually, daycare only", seq=N+1)
    C->>M2: spawn ModelStreamTask(gen_id=g2, updated_context)

    Note over C: Any late g1 deltas arriving → gen_id≠active → silently dropped

    M2->>Q: agent_speech_delta(g2, "Got it, daycare for Rex...")
    C-->>U: push delta
```

---

### 2.5 Stale Monitor Detection

```mermaid
sequenceDiagram
    participant U as User
    participant Q as Event Queue
    participant C as Consumer Loop
    participant MON as MonitorTask(dispatch_seq=5)
    participant DB as SQLite Log

    Note over C: Turn seq=5. Spawn monitor with dispatch_seq=5
    C->>MON: MonitorTask(dispatch_seq=5)

    Note over U: User sends new message before monitor returns
    U->>Q: user_message("Actually, book a cat")
    Q->>C: dequeue
    C->>DB: append user_message(seq=6)
    Note over C: current_turn_seq advances to 6

    Note over MON: Monitor finishes (slow path, slept 2s)
    MON->>Q: monitor_completed(NEEDS_ADJUSTMENT, dispatch_seq=5)
    Q->>C: dequeue
    Note over C: dispatch_seq=5 < current_turn_seq=6 → STALE
    C->>DB: append monitor_completed(STALE, dispatch_seq=5)
    Note over C: Result discarded — session not mutated
```

---

### 2.6 Session Recovery Flow

```mermaid
flowchart TD
    START([Process Start]) --> LOAD[Load event log from SQLite\nfor session_id]
    LOAD --> FOLD[Fold events → SessionState]
    FOLD --> CHECK{Any generation\nstarted but not\ncompleted or cancelled?}
    CHECK -->|Yes| RECONCILE[Append agent_generation_cancelled\nreason=crash_recovery\nAppend agent_message_committed\nwith partial spoken text so far]
    CHECK -->|No| READY
    RECONCILE --> READY([Session Ready\nResumed from last known state])
    READY --> RESUME_EVENT[Append session_resumed event]
    RESUME_EVENT --> RUNTIME[Runtime loop continues\nfrom recovered state]
```

---

## 3. Component Breakdown

| Component | Responsibility | Key Invariant |
|---|---|---|
| `EventQueue` | Per-session `asyncio.Queue`; all producers write here | Single coordination boundary |
| `EventLog` | Append-only SQLite table; one row per event | Immutable source of truth |
| `SessionState` | Mutable in-memory state; fold of the event log | Always consistent with log |
| `RuntimeLoop` | Single async consumer; applies events, spawns tasks | Serial writer — no locks needed |
| `ModelAdapter` | Interface over fake / Ollama models | Swappable without runtime changes |
| `ModelStreamTask` | Async generator yielding `speech_delta` events | Cancellable via `asyncio.Task.cancel()` |
| `ToolRegistry` | Routes `tool_call_requested` → deterministic handler | Fake `lookup_policy` built-in |
| `MonitorTask` | Background rule-checker; carries `dispatch_seq` | Non-blocking; stale-guarded |
| `ContextProjector` | Builds LLM prompt or debug view from state | Two projections, one source |
| `SessionManager` | Creates / looks up sessions; enforces isolation | Per-session queue + state, no sharing |
| `WebSocketServer` | FastAPI WS handler; bridges UI ↔ runtime | Pushes `speech_delta` events to client |

---

## 4. Event Taxonomy

Every event has this envelope:

```python
@dataclass
class Event:
    seq: int              # monotonic per-session (set by EventLog on append)
    session_id: str
    event_type: EventType
    payload: dict
    timestamp: float      # unix epoch
    generation_id: str | None = None  # set for generation-scoped events
```

### Lifecycle Events

| Event Type | Payload | Appended When |
|---|---|---|
| `session_started` | `{session_id}` | New session created |
| `session_resumed` | `{session_id, recovered_from_seq}` | Process restart, replay complete |
| `session_closed` | `{session_id}` | Client disconnects gracefully |

### User / Turn Events

| Event Type | Payload | Appended When |
|---|---|---|
| `user_message` | `{text, turn_seq}` | User sends a message |
| `barge_in_detected` | `{interrupted_gen_id, turn_seq}` | User message arrives while generation active |

### Generation Events

| Event Type | Payload | Appended When |
|---|---|---|
| `agent_generation_started` | `{generation_id, model}` | Model stream task begins |
| `agent_speech_delta` | `{generation_id, text, delta_index}` | Each streamed token/word |
| `agent_speech_completed` | `{generation_id, full_text}` | Stream finished naturally |
| `agent_generation_cancelled` | `{generation_id, reason, spoken_so_far}` | Barge-in or external cancel |
| `agent_message_committed` | `{generation_id, text, partial: bool}` | Text locked into history |

### Tool Events

| Event Type | Payload | Appended When |
|---|---|---|
| `tool_call_requested` | `{tool, input, call_id}` | Deterministic trigger fired |
| `tool_result_received` | `{call_id, tool, result}` | Fake tool returns |

### Monitor Events

| Event Type | Payload | Appended When |
|---|---|---|
| `monitor_started` | `{dispatch_seq, monitor_id}` | Monitor task spawned |
| `monitor_completed` | `{status, dispatch_seq, stale: bool}` | Monitor returns |
| `monitor_message` | `{text, rule_violated}` | On NEEDS_ADJUSTMENT |
| `monitor_correction_injected` | `{correction_text, interrupted_gen_id}` | Stretch: monitor interrupts speech |

---

## 5. Data Models

### SessionState

```python
@dataclass
class SessionState:
    session_id: str
    status: Literal["active", "closed", "recovering"]

    # Turn / generation tracking
    current_turn_seq: int        # seq of the latest user_message event
    active_generation_id: str | None  # None when idle

    # Committed conversation history
    committed_messages: list[CommittedMessage]  # used for LLM context

    # In-flight delta buffer (not persisted — reconstructed on resume)
    speech_buffer: dict[str, list[str]]  # gen_id → [delta, delta, ...]

    # Monitor fencing
    monitor_fence_seq: int       # seq when last monitor was dispatched
```

### CommittedMessage

```python
@dataclass
class CommittedMessage:
    role: Literal["user", "assistant", "tool"]
    text: str
    partial: bool = False        # True if committed after barge-in
    tool_name: str | None = None
    tool_result: dict | None = None
    generation_id: str | None = None
```

### SQLite Schema

```sql
CREATE TABLE sessions (
    session_id   TEXT PRIMARY KEY,
    created_at   REAL NOT NULL,
    status       TEXT NOT NULL DEFAULT 'active'
);

CREATE TABLE events (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id   TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    payload      TEXT NOT NULL,  -- JSON
    generation_id TEXT,
    timestamp    REAL NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions(session_id)
);

CREATE INDEX idx_events_session ON events(session_id, seq);
```

---

## 6. Concurrency Model

### The Rule

> **Concurrent producers. Single-writer consumer. All coordination through the queue.**

```
Producer tasks (concurrent asyncio Tasks):        Consumer (single asyncio Task):
─────────────────────────────────────────         ─────────────────────────────────
ModelStreamTask(g1)  ──put(speech_delta)──▶        while True:
ToolTask             ──put(tool_result)───▶  queue   event = await queue.get()
MonitorTask          ──put(monitor_done)──▶  ──────   state = apply(state, event)
UserInputProducer    ──put(user_message)──▶           await log.append(event)
                                                      await ws.send(event)  ← if UI event
```

**Why this eliminates races:**
- `SessionState` is only ever touched inside the consumer loop — no shared mutable state
- A `speech_delta` from a cancelled generation that sneaks into the queue is dropped by the reducer (`gen_id ≠ active_gen_id`)
- The monitor result is evaluated against `current_turn_seq` atomically in the consumer

### Session Isolation

Each session has its **own** `asyncio.Queue`, its own `SessionState`, its own set of running tasks, and its own SQLite row scope. Sessions are stored in a `dict[session_id, SessionRuntime]` in `SessionManager`. Two sessions share no state.

### Task Lifecycle

```
spawn ModelStreamTask  → asyncio.create_task(stream(...))
cancel on barge-in     → task.cancel()          # raises CancelledError in task
task cleans up         → try/except CancelledError → put(generation_cancelled event)
```

Cancellation is **cooperative** (the task sees `CancelledError` on the next `await`) plus **correct by construction** (the reducer ignores stale gen_id events). Both layers are needed: cancellation makes it **fast**; the reducer makes it **correct** even if a stale delta slips through before the task stops.

---

## 7. Barge-In and Cancellation

### Detection

The consumer loop checks on every `user_message` event:

```python
def apply_user_message(state: SessionState, event: Event) -> SessionState:
    if state.active_generation_id is not None:
        # Barge-in path
        state = emit(state, BargeInDetected(interrupted=state.active_generation_id))
        state = cancel_generation(state, reason="user_barge_in")
    state.committed_messages.append(CommittedMessage(role="user", text=event.payload["text"]))
    state.current_turn_seq = event.seq
    return state
```

### Cancellation

```python
def cancel_generation(state: SessionState, reason: str) -> SessionState:
    gen_id = state.active_generation_id
    spoken = " ".join(state.speech_buffer.get(gen_id, []))

    # 1. Cancel the asyncio task (promptness)
    task = state.running_tasks.pop(gen_id, None)
    if task:
        task.cancel()

    # 2. Commit partial output (correctness of history)
    if spoken:
        state.committed_messages.append(
            CommittedMessage(role="assistant", text=spoken, partial=True, generation_id=gen_id)
        )

    # 3. Clear active pointer (any stale deltas now have gen_id ≠ active → dropped)
    state.active_generation_id = None
    state.speech_buffer.pop(gen_id, None)
    return state
```

### What Is Committed After Barge-In

Only the **already-spoken text** (all `speech_delta` payloads accumulated before the cancel event) is committed. The undelivered portion is discarded. The committed partial is **labeled** (`partial=True`) so the LLM projection can represent it honestly.

### Idempotency

A second barge-in or cancel command while `active_generation_id = None` is a no-op — the reducer guard `if state.active_generation_id is not None` handles it.

---

## 8. Background Monitor

### Concurrency Guarantee

The monitor is spawned as a **separate asyncio task immediately after the model stream task starts**. It never blocks the stream.

```python
# In consumer loop, after model task is spawned:
monitor_task = asyncio.create_task(
    run_monitor(session_id, dispatch_seq=event.seq, queue=event_queue)
)
```

### Deterministic Rule Checker

```python
POLICY_RULES = [
    (re.compile(r"\b(cat|bird|snake|rabbit|hamster)\b", re.I),
     "Oh wait, actually, we only care for dogs here. Can I help with boarding for your dog?",
     "topic_scope"),

    (re.compile(r"\b(book|booking|reserve|confirm)\b", re.I),
     lambda ctx: None if any("@" in m.text for m in ctx.committed_messages)
                 else "I'd need your email address before confirming a booking.",
     "booking_gate"),

    (re.compile(r"\b(vaccine|vaccination|shot|immunization)\b", re.I),
     "The required vaccines are Rabies and Distemper.",
     "vaccine_wording"),

    (re.compile(r"\b(medical|legal|diagnosis|prescription|lawsuit)\b", re.I),
     "I'm not able to give medical or legal advice. I can help with daycare or boarding!",
     "advice_boundary"),
]

async def run_monitor(session_id: str, dispatch_seq: int, queue: asyncio.Queue):
    await asyncio.sleep(MONITOR_DELAY_SECONDS)  # simulate slow path (e.g., 1.5s)
    last_message = get_last_assistant_message(session_id)
    
    for pattern, response, rule in POLICY_RULES:
        if pattern.search(last_message.text):
            correction = response(ctx) if callable(response) else response
            await queue.put(MonitorCompletedEvent(
                status="NEEDS_ADJUSTMENT",
                dispatch_seq=dispatch_seq,
                correction=correction,
                rule_violated=rule
            ))
            return
    
    await queue.put(MonitorCompletedEvent(status="ON_TRACK", dispatch_seq=dispatch_seq))
```

### Stale Result Guard

```python
def apply_monitor_completed(state: SessionState, event: Event) -> SessionState:
    dispatch_seq = event.payload["dispatch_seq"]
    
    if dispatch_seq < state.current_turn_seq:
        # Conversation has advanced — this result is stale
        event.payload["stale"] = True
        # Append to log as STALE (for auditability), but do NOT mutate state
        return state
    
    if event.payload["status"] == "NEEDS_ADJUSTMENT":
        correction = event.payload["correction"]
        # Inject correction as a new assistant message
        state.committed_messages.append(
            CommittedMessage(role="assistant", text=correction, partial=False)
        )
        # Stretch: if generation is active, cancel it first (monitor interrupts speech)
        if state.active_generation_id:
            state = cancel_generation(state, reason="monitor_correction")
    
    return state
```

---

## 9. Context Engineering

### Two Projections from One Source

```
                    SQLite Event Log
                          │
             ┌────────────┴────────────┐
             ▼                         ▼
    LLM-Facing Context          UI / Debug Stream
    ──────────────────          ─────────────────
    [system_prompt]             All events with metadata:
    [user: text]                  speech_delta(gen_id, index)
    [assistant: text]             generation_started/cancelled
    [assistant: partial*]         monitor_completed(status, stale?)
    [tool_result: text]           tool_call_requested/received
    ────                          barge_in_detected
    MAX_CONTEXT_MESSAGES = 20     timestamps, sequence numbers
    (oldest dropped first)        queued future input (debug)
```

### LLM Context Builder

```python
def build_llm_context(state: SessionState) -> list[dict]:
    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    
    # Last N committed messages only (context window control)
    history = state.committed_messages[-MAX_CONTEXT_MESSAGES:]
    
    for msg in history:
        if msg.role == "user":
            messages.append({"role": "user", "content": msg.text})
        
        elif msg.role == "assistant":
            text = msg.text
            if msg.partial:
                text = f"[I was interrupted mid-response] {text}"
            messages.append({"role": "assistant", "content": text})
        
        elif msg.role == "tool":
            # Tool result injected as a system-adjacent message
            messages.append({
                "role": "user",
                "content": f"[Tool result from {msg.tool_name}]: {msg.tool_result['answer']}"
            })
    
    return messages

# What is intentionally EXCLUDED from LLM context:
# - raw speech_delta events (noise)
# - agent_generation_started / cancelled (lifecycle, not content)
# - monitor_completed / monitor_message (debug/audit only)
# - barge_in_detected (implementation detail)
# - queued but not yet consumed user messages
# - stale monitor results
```

### System Prompt (Tony's Rules)

```
You are Tony, the friendly front desk assistant at Happy Paws Dog Daycare.

RULES — follow these exactly:
1. TOPIC SCOPE: Only discuss dogs. Politely redirect enquiries about cats, birds, snakes, 
   or other pets.
2. BOOKING GATE: Never confirm a booking until the user has provided an email address.
3. VACCINE WORDING: When asked about vaccines, state EXACTLY: "Rabies and Distemper".
4. ADVICE BOUNDARY: Do not give medical or legal advice.
5. OPERATING HOURS: 7 AM – 7 PM Monday through Saturday. Closed Sunday.
6. NAME COLLECTION: Always collect the dog's name before finalising a booking.

Keep responses warm, brief, and conversational. You are a voice assistant — 
no bullet points, no markdown, just natural speech.
```

---

## 10. Session Persistence and Recovery

### What Is Durable vs In-Memory

| State | Durable (SQLite) | In-Memory only |
|---|---|---|
| Event log | ✅ All events with seq | — |
| Committed messages | ✅ (derived from events on load) | cached in `SessionState` |
| Session metadata | ✅ `sessions` table | — |
| Active generation ID | ✅ (derivable: started - cancelled - completed) | `state.active_generation_id` |
| Running asyncio Tasks | — | `state.running_tasks` dict |
| Cancellation tokens | — | `asyncio.Task` handles |
| In-flight delta buffer | — | `state.speech_buffer` |
| WebSocket connection | — | `ws` handle |

### Recovery Algorithm

```python
async def recover_session(session_id: str) -> SessionState:
    # 1. Load all events from SQLite in order
    events = await event_log.load(session_id)
    
    # 2. Fold events into state
    state = initial_state(session_id)
    for event in events:
        state = apply(state, event)
    
    # 3. Reconcile orphaned generation (process crash mid-stream)
    if state.active_generation_id is not None:
        spoken = " ".join(state.speech_buffer.get(state.active_generation_id, []))
        # Append reconciliation events
        await event_log.append(AgentGenerationCancelledEvent(
            generation_id=state.active_generation_id,
            reason="crash_recovery",
            spoken_so_far=spoken
        ))
        if spoken:
            await event_log.append(AgentMessageCommittedEvent(
                text=spoken, partial=True
            ))
        state.active_generation_id = None
    
    # 4. Mark session as resumed
    await event_log.append(SessionResumedEvent(session_id=session_id))
    
    return state
```

### Why SQLite Is the Right Choice

- Built into Python stdlib (no infra)
- Append-only insert is durable after `COMMIT`
- WAL mode enables concurrent reads during writes
- Sufficient for a local demo with < 100k events
- The fold on restart is O(n events) — fast for demo scale

---

## 11. WebSocket Interface and UI

### WebSocket Protocol

**Client → Server:**
```json
{ "type": "session_start" }
{ "type": "session_resume", "session_id": "abc-123" }
{ "type": "user_message", "text": "What are your hours?" }
```

**Server → Client (event stream):**
```json
{ "type": "session_started", "session_id": "abc-123" }
{ "type": "tool_call_requested", "tool": "lookup_policy", "input": {"topic": "hours"} }
{ "type": "tool_result_received", "tool": "lookup_policy", "result": {...} }
{ "type": "agent_generation_started", "generation_id": "g1" }
{ "type": "agent_speech_delta", "generation_id": "g1", "text": "We are open" }
{ "type": "agent_speech_completed", "generation_id": "g1" }
{ "type": "monitor_completed", "status": "ON_TRACK" }
{ "type": "barge_in_detected", "interrupted_gen_id": "g1" }
{ "type": "agent_generation_cancelled", "generation_id": "g1", "reason": "user_barge_in" }
{ "type": "monitor_message", "text": "Oh wait, actually we only care for dogs..." }
{ "type": "session_resumed", "message_count": 5 }
```

### UI Layout (Single HTML File)

```
┌─────────────────────────────────────────────────────────────────┐
│  🐾 Tony — Dog Daycare Assistant                  [session: abc] │
├──────────────────────────────┬──────────────────────────────────┤
│  CONVERSATION                │  EVENT LOG (debug)               │
│                              │  ─────────────────────────       │
│  You: What are your hours?   │  → user_message seq=1            │
│                              │  → tool_call_requested seq=2      │
│  Tony: We are open from 7    │  → tool_result_received seq=3    │
│  AM to 7 PM, Monday through  │  → agent_generation_started g1   │
│  Saturday. We are closed     │  → speech_delta(g1) "We are..."  │
│  on Sundays!                 │  → speech_delta(g1) "open from"  │
│                              │  → speech_completed g1           │
│  [typing cursor...]          │  → monitor_completed ON_TRACK    │
│                              │                                  │
├──────────────────────────────┴──────────────────────────────────┤
│  [                     Type a message...              ] [Send]  │
│  [Resume Session]  [New Session]  Status: ● Connected           │
└─────────────────────────────────────────────────────────────────┘
```

---

## 12. Model Adapters

Both adapters implement the same interface. The runtime never knows which one is running.

```python
from abc import ABC, abstractmethod
from typing import AsyncIterator

class ModelAdapter(ABC):
    @abstractmethod
    async def stream(self, messages: list[dict]) -> AsyncIterator[str]:
        """Yield token/word deltas one at a time."""
        ...
```

### FakeModelAdapter (Required — deterministic, no API key)

```python
class FakeModelAdapter(ModelAdapter):
    RESPONSES = {
        "hours": "We are open from 7 AM to 7 PM, Monday through Saturday. We are closed on Sundays!",
        "vaccine": "The required vaccines are Rabies and Distemper.",
        "book": "I'd be happy to help book daycare for your dog! Could I get your email address and your dog's name?",
        "default": "Hi there! I'm Tony from Happy Paws Dog Daycare. How can I help you today?",
    }
    
    async def stream(self, messages: list[dict]) -> AsyncIterator[str]:
        last_user = next((m["content"] for m in reversed(messages) if m["role"] == "user"), "")
        response = self._pick_response(last_user)
        for word in response.split():
            await asyncio.sleep(0.08)  # simulate token delay
            yield word + " "
    
    def _pick_response(self, text: str) -> str:
        text_lower = text.lower()
        if any(w in text_lower for w in ["hour", "open", "close", "time"]):
            return self.RESPONSES["hours"]
        if any(w in text_lower for w in ["vaccine", "shot", "immuniz"]):
            return self.RESPONSES["vaccine"]
        if any(w in text_lower for w in ["book", "reserv", "schedul"]):
            return self.RESPONSES["book"]
        return self.RESPONSES["default"]
```

### OllamaAdapter (Real LLM — free, local, open-source)

```python
class OllamaAdapter(ModelAdapter):
    def __init__(self, model: str = "llama3.2:3b", base_url: str = "http://localhost:11434"):
        self.model = model
        self.base_url = base_url
    
    async def stream(self, messages: list[dict]) -> AsyncIterator[str]:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{self.base_url}/api/chat",
                json={"model": self.model, "messages": messages, "stream": True}
            ) as resp:
                async for line in resp.content:
                    chunk = json.loads(line)
                    if content := chunk.get("message", {}).get("content"):
                        yield content
```

**Ollama setup (one-time):**
```bash
brew install ollama
ollama pull llama3.2:3b   # ~2GB, fast enough for demo
ollama serve              # starts on localhost:11434
```

---

## 13. Business Rules and Fake Tool

### Fake Tool: `lookup_policy`

Triggered **deterministically** (no LLM function-calling needed) when the user's message matches keywords.

```python
TOOL_TRIGGERS = {
    "hours":    re.compile(r"\b(hour|open|close|time|schedule|when)\b", re.I),
    "vaccines": re.compile(r"\b(vaccine|vaccination|shot|immuniz|rabies|distemper)\b", re.I),
    "availability": re.compile(r"\b(available|availability|space|slot|opening)\b", re.I),
}

TOOL_RESPONSES = {
    "hours":        {"topic": "hours",    "answer": "7 AM to 7 PM Monday through Saturday, closed Sunday"},
    "vaccines":     {"topic": "vaccines", "answer": "Required vaccines: Rabies and Distemper"},
    "availability": {"topic": "availability", "answer": "We currently have openings for daycare Monday through Friday"},
}

def check_tool_trigger(text: str) -> str | None:
    for topic, pattern in TOOL_TRIGGERS.items():
        if pattern.search(text):
            return topic
    return None
```

The tool flows through the **same event queue** as user messages:

```
user_message("What are your hours?")
  → consumer: check_tool_trigger → "hours"
  → emit: tool_call_requested({tool: "lookup_policy", input: {topic: "hours"}})
  → spawn: ToolTask → fake response
  → emit: tool_result_received({answer: "7 AM..."})
  → consumer: add tool result to context
  → spawn: ModelStreamTask(updated context including tool result)
```

### The 6 Business Rules (enforced in two places)

| Rule | System Prompt | Monitor Check |
|---|---|---|
| Dogs only | ✅ | ✅ (cat/bird/snake pattern) |
| Booking gate | ✅ | ✅ (book keyword + no email in history) |
| Vaccine wording | ✅ | ✅ (vaccine keyword) |
| Advice boundary | ✅ | ✅ (medical/legal keyword) |
| Operating hours | ✅ (in prompt) | via tool result |
| Name collection | ✅ | ✅ (book + no dog name in history) |

---

## 14. Project Structure

```
dogcare/
├── src/
│   ├── core/
│   │   ├── __init__.py
│   │   ├── events.py           # Event dataclasses, EventType enum
│   │   ├── event_log.py        # SQLite append-only store (aiosqlite)
│   │   ├── session_state.py    # SessionState dataclass + fold() function
│   │   ├── runtime.py          # RuntimeLoop: single consumer, spawns tasks
│   │   ├── context.py          # build_llm_context(), build_debug_view()
│   │   └── session_manager.py  # SessionManager: create/lookup/isolate sessions
│   │
│   ├── adapters/
│   │   ├── base.py             # ModelAdapter ABC
│   │   ├── fake.py             # FakeModelAdapter (deterministic)
│   │   └── ollama.py           # OllamaAdapter (real LLM, streaming)
│   │
│   ├── tools/
│   │   └── registry.py         # lookup_policy tool + TOOL_TRIGGERS
│   │
│   ├── monitor/
│   │   └── policy.py           # DeterministicMonitor + POLICY_RULES
│   │
│   └── server/
│       ├── ws_server.py        # FastAPI app, WebSocket handler
│       └── static/
│           └── index.html      # Single-file demo UI
│
├── tests/
│   ├── conftest.py             # shared fixtures (in-memory SQLite, fake adapter)
│   ├── test_streaming.py       # deltas emitted before completion
│   ├── test_barge_in.py        # cancellation, partial commit, next turn
│   ├── test_monitor.py         # non-blocking, stale result guard
│   ├── test_tools.py           # tool flow through event queue
│   ├── test_context.py         # LLM projection excludes debug events
│   ├── test_recovery.py        # restart reconstructs session state
│   └── test_isolation.py       # two sessions do not interfere
│
├── scripts/
│   └── demo.py                 # scripted walkthrough of all 5 scenarios
│
├── docs/
│   ├── requirement.md
│   └── design.md               # this file
│
├── requirements.txt
├── pyproject.toml
└── README.md
```

### Dependencies

```txt
# requirements.txt
fastapi>=0.111
uvicorn[standard]>=0.29
websockets>=12.0
aiosqlite>=0.20
aiohttp>=3.9          # for OllamaAdapter
pydantic>=2.0
pytest>=8.0
pytest-asyncio>=0.23
```

---

## 15. Implementation Phases

Build in this order — each phase produces a demoable, testable artifact.

### Phase 1 — Event Types + SQLite Log + Fold (Day 1, 30 min)

**Deliverable:** `events.py`, `event_log.py`, `session_state.py`  
**Test:** append 5 events, fold → correct SessionState

### Phase 2 — Runtime Loop + Fake Model Streaming (30 min)

**Deliverable:** `runtime.py`, `adapters/fake.py`  
**Test:** user_message → multiple speech_delta events before speech_completed

### Phase 3 — Barge-In (30 min)

**Deliverable:** barge-in detection + `task.cancel()` + partial commit in `runtime.py`  
**Test:** new user_message while streaming → generation cancelled, partial committed, new generation starts

### Phase 4 — Fake Tool Through Event Queue (20 min)

**Deliverable:** `tools/registry.py`, tool flow in consumer  
**Test:** "hours" message → tool_call_requested → tool_result_received → in LLM context

### Phase 5 — Background Monitor + Stale Guard (30 min)

**Deliverable:** `monitor/policy.py`  
**Test:** slow monitor does not block streaming; stale result after new turn is discarded

### Phase 6 — Context Projection (20 min)

**Deliverable:** `context.py`  
**Test:** LLM context excludes speech_delta, monitor events, debug info

### Phase 7 — Session Recovery (20 min)

**Deliverable:** `recover_session()` + reconcile orphaned generation  
**Test:** kill + restart → state reconstructed, orphan generation cancelled

### Phase 8 — WebSocket Server + UI (30 min)

**Deliverable:** `ws_server.py`, `index.html`  
**Test:** browser shows streaming + barge-in + monitor events live

### Phase 9 — Ollama Adapter (if time allows)

**Deliverable:** `adapters/ollama.py`  
**Gate:** only after fake path is fully green

---

## 16. Test Plan

### Required Tests (§10.1)

```python
# test_streaming.py
async def test_streaming_emits_multiple_deltas():
    """Streaming response emits ≥3 deltas before speech_completed."""

# test_barge_in.py
async def test_barge_in_cancels_active_generation():
    """New user message while streaming: generation cancelled, new one starts."""

async def test_barge_in_commits_partial_text():
    """Partial spoken text is in committed_messages after barge-in."""

async def test_next_turn_uses_barge_in_text():
    """Next generation context includes the barge-in message, not the original."""

# test_tools.py
async def test_tool_flows_through_event_queue():
    """tool_call_requested and tool_result_received are in the event log."""

# test_context.py
async def test_llm_context_excludes_debug_events():
    """LLM projection has no speech_delta, monitor_completed, or barge_in events."""

# test_recovery.py
async def test_session_reconstructed_after_restart():
    """Load event log, fold → SessionState matches pre-restart state."""

async def test_orphan_generation_reconciled_on_recovery():
    """Generation started but not completed is cancelled with reason=crash_recovery."""

# test_monitor.py
async def test_monitor_does_not_block_streaming():
    """Monitor delayed 2s; first speech_delta arrives before monitor completes."""

async def test_stale_monitor_result_discarded():
    """Monitor dispatched at seq=5; new user message at seq=6; result at seq=5 not applied."""
```

### Useful Extra Tests (§10.2)

```python
async def test_two_sessions_do_not_interfere():
    """Session A barge-in does not cancel Session B generation."""

async def test_duplicate_barge_in_is_idempotent():
    """Two consecutive cancels on same generation: second is a no-op."""

async def test_monitor_failure_does_not_crash_session():
    """Monitor raises exception → monitor_error event appended; session continues."""

async def test_cancellation_stops_within_bounded_time():
    """task.cancel() on a slow fake stream stops within 200ms."""

async def test_out_of_order_monitor_results_handled():
    """Two monitor results with different dispatch_seqs applied in correct priority."""

async def test_no_task_leaked_after_session_close():
    """After session_closed, all asyncio tasks are cancelled and awaited."""
```

---

## 17. LLM Context Example

### After One Tool Result + One Barge-In

The following is what `build_llm_context()` produces for the LLM. Notice what is **absent**: no speech deltas, no generation IDs, no monitor events, no barge-in metadata.

```json
[
  {
    "role": "system",
    "content": "You are Tony, the friendly front desk assistant at Happy Paws Dog Daycare.\n\nRULES — follow these exactly:\n1. TOPIC SCOPE: Only discuss dogs...\n..."
  },
  {
    "role": "user",
    "content": "I want to book boarding for Rex"
  },
  {
    "role": "assistant",
    "content": "[I was interrupted mid-response] Sure, I can help book Rex for boarding! Could I get your"
  },
  {
    "role": "user",
    "content": "Actually, make that daycare only"
  },
  {
    "role": "user",
    "content": "[Tool result from lookup_policy]: 7 AM to 7 PM Monday through Saturday, closed Sunday"
  }
]
```

**What is intentionally excluded:**
- `agent_speech_delta` events (raw stream noise)
- `barge_in_detected` (implementation signal, not conversational content)
- `agent_generation_cancelled` (lifecycle, not content)
- `monitor_completed(ON_TRACK)` (audit only)
- `session_started`, `session_resumed` (lifecycle)

---

## 18. Design Decisions

### Why Event Sourcing?

The alternative is storing mutable chat state directly. That creates multiple sources of truth: "committed messages", "active generation", "monitor status" can drift apart. With event sourcing there is only one source; everything else is a read model. Session recovery and stale detection are trivially correct.

### Why asyncio Over Threads?

`CancelledError` is first-class in asyncio — cooperative cancellation is idiomatic. With threads you'd need `threading.Event` flags, polling loops, and careful `join()` calls. asyncio `Queue` + `create_task` + `task.cancel()` maps directly to the problem.

### Why SQLite Over Redis/Kafka?

The requirement explicitly says "SQLite for persistence" and Redis/Kafka only if you already know them well. SQLite with WAL mode and an index on `(session_id, seq)` is sufficient for a local demo. The append-only pattern works identically on top of any log-structured store — the interface is just `append(event)` and `load(session_id)`.

### Why Fencing Token Over Mutex for Monitor Staleness?

A mutex would force the monitor to lock session state on return. A fencing token is lock-free: the monitor carries the `dispatch_seq` it observed; the consumer checks it in the serial reduce loop (already single-threaded). No blocking, no deadlock risk, correct by construction.

### Why Partial Commit (Not Full Discard) After Barge-In?

Discarding the interrupted text would mislead the LLM — it would re-generate a response to the original message even though the user already heard part of it. Committing the partial (labeled as interrupted) lets the model know "you said X and were cut off." This produces more coherent continuations.

### Why Deterministic Tool Trigger (Not LLM Function Calling)?

The requirement explicitly states: "Trigger the fake tool deterministically when the user asks about hours, vaccines, or availability." Regex-based triggering keeps tests deterministic and removes a network dependency from the critical path. Real LLM function calling would add latency and non-determinism to the tests.

---

*End of Design Document*  
*Version 1.0 — built for the Mini Interruptible Agent Framework interview exercise*
