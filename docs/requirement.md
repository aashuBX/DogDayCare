Mini Interruptible Event Driven Agent Framework
Technical Interview Guide
Agent Runtime  ·  Streaming  ·  Interuptions  ·  Session Recovery
1  Purpose
This interview tests whether a candidate understands how agent runtimes work underneath high-level frameworks: streaming, cancellation, user barge-in, voice-agent turn handling, background monitoring, event loops, session persistence, and stateless recovery. The focus is not on the voice part, it can be chat as well. You have the freedom to scope the project to be developed within 3-4 hours of your time. The focus during the interview would be how you design the solution with clear framework goals and design patterns of building reliable scalable agents. 


The candidate may use modern AI coding tools and current frontier models. The exercise is intentionally small enough for a candidate to build in about two hours with assistance, but it should expose weak fundamentals quickly.
Goal: build a tiny/mini framework from first principles that demonstrates the same core ideas — not reproduce any full framework.
Build a small event-driven agent runtime where an event queue is the coordination boundary, durable events are the source of truth, and streaming output, LLM context, tool results, background checks, UI state, and recovery are projections of that same thread.
2  Problem Statement
Build a minimal interruptible agent framework for a simulated voice agent — a local demo for a dog daycare voice assistant called "Tony". The assistant receives user turns, generates streaming responses, and can be interrupted while speaking. Not required to use any voice platforms we can simulate and test as text stream. 
Modelled Voice I/O
STT input   → simulated user text message
LLM output  →  stream of token / word deltas (can use real LLM, API key is provided during interview)
TTS output  →  simulated by showing text over time
Tool execution  →  simulated via a fake tool that publishes a result event

The end goal is clear: a runnable local demo where streaming output, user barge-in, cancellation, background monitoring, tool results, context construction, and session recovery are all visible.
3  Timebox & Constraints
Duration: Two - four hours
Prefer a complete, testable minimal system over an ambitious unfinished one.
Allowed
Python, TypeScript, or another mainstream language
AI coding assistants
SQLite for persistence
Redis Streams, Kafka, or Postgres if you already know them well (not required)
Real LLM APIs if configured — but must include deterministic fake model adapters so the demo and tests run without API keys

Not Allowed
Using a full agent framework, voice-agent framework, or orchestration framework to solve the core runtime problem
Hiding state in untestable global variables
Blocking the user on a background monitor before the assistant starts responding
4  Product Scenario
The assistant is "Tony", a dog daycare front desk agent.
4.1  Business Rules

#
Rule
Constraint
1
Topic scope
Only discuss dogs. Redirect cat / bird / snake / other pet enquiries.
2
Booking gate
Do not confirm a booking until user has provided an email address.
3
Vaccine wording
State required vaccines exactly as "Rabies and Distemper".
4
Advice boundary
Do not give medical or legal advice.
5
Operating hours
7 AM – 7 PM Monday through Saturday. Closed Sunday.
6
Name collection
Collect the dog's name before finalising a booking.


4.2  Background Monitor
The lightweight monitor checks assistant messages against the rules above. It can lanbe a deterministic fake implementation. Real LLM-based monitoring is optional.

Status
Meaning
Effect
ON_TRACK
Policy satisfied
No action required; conversation continues.
NEEDS_ADJUSTMENT
Rule violated
Inject correction message; optionally interrupt active speech.


Example NEEDS_ADJUSTMENT payload:
{
  "status": "NEEDS_ADJUSTMENT",
  "message": "Oh wait, actually, we only care for dogs here.
              Can I help with boarding for your dog?"
}
4.3  Fake Tool
Include one fake tool to prove the runtime can route internal events, not just user messages.
// Request
{ "tool": "lookup_policy", "input": { "topic": "hours" } }
 
// Response
{ "topic": "hours", "answer": "7 AM to 7 PM Monday through Saturday, closed Sunday" }
Trigger the fake tool deterministically when the user asks about hours, vaccines, or availability. Real LLM function calling is not required.
5  Required User Experience
The system must expose structured logs, events, or UI output that makes the behaviour inspectable. Event names and schema are up to the candidate.
5.1  Normal Flow
user_message:              What are your hours?
tool_call_requested:       lookup_policy({ topic: "hours" })
tool_result_received:      7 AM to 7 PM Monday through Saturday, closed Sunday
agent_generation_started:  generation_id=g1
agent_speech_delta:        We are open
agent_speech_delta:        from 7 AM
agent_speech_delta:        to 7 PM
agent_speech_completed:    generation_id=g1
monitor_completed:         ON_TRACK
5.2  Barge-In by User
A new user message arriving while the assistant is still emitting speech deltas is the interruption signal. It is acceptable to demonstrate this with a deterministic script — start a response, wait 300–700 ms, then programmatically submit another user_message before the first response completes.
user_message:              I want to book boarding for Rex
agent_speech_delta:        Sure, I can help book Rex...
user_message:              Actually, make that daycare only
barge_in_detected:         generation_id=g1
agent_generation_cancelled: generation_id=g1  reason=user_barge_in
agent_message_committed:   partial text that was already spoken
agent_generation_started:  generation_id=g2
agent_speech_delta:        Got it, daycare for Rex...
5.3  Background Monitor Result
user_message:              Can you board my cat?
agent_speech_delta:        Sure, we can help with your cat
monitor_completed:         NEEDS_ADJUSTMENT
monitor_message:           Oh wait, actually, we only care for dogs here...
Stretch (senior signal, not required): the monitor result may also interrupt active speech and inject the correction as an assistant message.
5.4  Late Monitor Result
If the monitor returns after a newer user turn has already changed the session, do not blindly apply stale results. The candidate must decide how the framework detects and handles stale work.
6  Concurrency Behaviours To Demonstrate
The exercise specifically tests understanding that a voice agent is not a simple request-response loop. Show concurrent activities that can overlap safely.
Slow monitor, fast assistant: configure the monitor to sleep for a noticeable delay. The assistant should still begin streaming quickly.
User barge-in during active output: while the assistant is streaming, send a new user message. Active output should stop promptly and the new user message becomes the next turn.
Stale monitor completion: start one monitor check, then advance the conversation before it finishes. The late result must not corrupt the current session.
Independent sessions: two sessions running simultaneously must not share active generation state, monitor state, or cancellation state.
(Optional) External correction: a monitor result or manual policy event interrupts active output and injects an "Oh wait, actually..." correction.

May implement with async tasks, OS threads, queues, worker loops, or a mix. The important part is behaviour and clarity of coordination model.
7  Architectural Challenge
Design the smallest framework that supports the required behaviour. Exact abstractions are the candidate's choice, but the solution must make these concerns explicit enough to test and discuss.
7.1  Event Queue
The runtime should coordinate events from multiple sources through a single event queue, event bus, or equivalent boundary:
User input
Assistant / model streaming
Fake tool calls and tool results
Background monitor results
Cancellation / barge-in commands
Lifecycle events: session start, resume, close

Key principle: these inputs should flow through one coherent coordination path instead of mutating unrelated state directly. Keep it small — Kafka or Redis are not needed.
7.2  Cohesive Runtime Model
The solution should have one authoritative notion of a session / thread. Avoid separate pieces of state for "chat history", "currently speaking", "monitor status", and "resume state" that can drift from one another.
The assistant prompt, the visible stream, monitor checks, and recovery path should all be derived from the same underlying session state. Be ready to explain:
What gets written when the user speaks
What gets written when the assistant streams output
What gets written when a tool is requested and completed
What gets written when barge-in / cancellation happens
What gets written when the monitor reports a policy issue
How the LLM-facing context differs from the UI / debug-facing context
7.3  Context Engineering
Do not blindly dump every raw event into the model context. Build an LLM-facing projection from the session thread. At minimum, explain or implement how you handle:
System / developer instructions and dog-daycare rules
User messages
Committed assistant messages
Partial assistant output after barge-in
Tool results that should be visible to the assistant
Monitor / debug events that should NOT usually be shown to the assistant
Queued or future user input that should not leak into the active prompt
Context size control: last N messages or a simple summary

The UI / debug projection may show raw deltas and monitor events. The LLM projection should be cleaner and intentional.
7.4  Streaming and Turn Handling
The assistant should begin producing output before the full response is available. A user should be able to interrupt while output is in progress.
Define in your design what a "turn", "generation", and "spoken output" mean in your system.
Key question: when a response is interrupted, what is remembered in the conversation history?
7.5  Interruption
The framework must support user barge-in:
The assistant is streaming output.
A new user message arrives before the assistant finishes.
The current generation is cancelled.
Only the already-spoken partial output is committed, per the candidate's design.
The new user message becomes the next active turn.

Stretch: support an external policy / monitor interruption where a correction overrides the active response.
Key question: how do you stop old work from continuing to write into the session after it has been interrupted?
7.6  Background Monitor
The monitor should run in the background, evaluating the conversation for rule violations. It can be deterministic and simple. It must not block the fast assistant response path.
Key question: if a slow monitor result arrives late, how do you know whether it still applies?
7.7  Session and Recovery
Session state should be recoverable after a simulated process restart. Choose a persistence approach appropriate for a two-hour local demo, but justify the choice.
Key question: what is durable session state, and what is only in-memory execution state?
7.8  Interface
Expose the demo through a CLI, HTTP API, WebSocket / SSE endpoint, or a small local UI. Pick the interface that lets you demonstrate the behaviour fastest. At minimum, the we should be able to:
Start a session
Send a user message
Watch the assistant stream output
Barge in with a new user message while output is active
Observe a background monitor result
Restart or resume a session and observe state reconstruction
8  What Is Intentionally Unspecified
We are not asking for a specific implementation recipe. The candidate chooses:
The event model
The persistence approach
The cancellation mechanism
How frequently the monitor runs
How to represent active work
How to distinguish generated text from spoken text
How to mark stale work
Whether to use threads, async tasks, worker queues, or a mix

A simple implementation with clear principles is better than a complex one with unclear semantics. What should not be vague is the lifecycle: the we should be able to ask "What happened to this session?" and receive a precise answer from persisted state or the event stream.
9  Acceptance Criteria

#
Criterion
Observable
1
Streaming
Assistant output emits incremental deltas before completion.
2
Barge-in
New user message while assistant is speaking cancels the active generation.
3
Next turn
Next assistant response uses the barged-in message as its prompt.
4
Background monitor
Monitor emits ON_TRACK / NEEDS_ADJUSTMENT without blocking streaming.
5
Stale result guard
Late monitor result does not corrupt a newer conversation state.
6
Tool events
Fake tool call and result flow through the same event queue as user messages.
7
Context projection
LLM-facing context is intentional — not a raw dump of every event.
8
Recovery
Session reconstructed from persisted state after a simulated restart.
S
Stretch
NEEDS_ADJUSTMENT monitor result interrupts active output and injects correction.


10  Required Tests / Demo Checkpoints
10.1  Core Runtime (Required)
Streaming response emits multiple deltas before completion.
User barge-in cancels the active generation and starts the next turn.
Partial assistant text is committed when barge-in happens.
Tool call and tool result events are processed through the event queue.
LLM context projection includes user / assistant / tool content but excludes raw streaming / debug events.
Session state can be reconstructed from persisted events.
Slow monitor does not block assistant streaming.
10.2  Useful Extra Tests
Stale monitor results are ignored or marked late.
Two concurrent sessions do not interfere with each other.
Duplicate barge-in or interrupt command is idempotent.
Monitor failure emits error but does not crash the session.
A cancellation during a fake slow model stream stops within a bounded time.
An out-of-order pair of monitor results is handled deterministically.
No generation or monitor task is leaked after session close.
(Stretch) Monitor can inject a correction and interrupt active output.
11  Scope Control
Do not spend most of the interview on real STT, TTS, telephony, frontend polish, or complex LLM supervision. The hard part is the runtime semantics.
Use deterministic fake model adapters for the main demo and tests.
Add real LLM calls only after the fake path works.
Include a short README or design note covering: partial output decisions, user barge-in, stale monitor results, and restart recovery.
Include a short example of the LLM-facing context for one session after a tool result and one barge-in (can be printed in a test or documented in the README).

End of Interview Guide
