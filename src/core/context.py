from __future__ import annotations
from .session_state import SessionState, CommittedMessage

MAX_CONTEXT_MESSAGES = 20

SYSTEM_PROMPT = """\
You are Tony, the friendly front desk assistant at Happy Paws Dog Daycare.

RULES — follow these exactly, every time:
1. TOPIC SCOPE: Only discuss dogs. Politely redirect cat, bird, snake, or other pet enquiries.
2. BOOKING GATE: Never confirm a booking until the user has provided an email address.
3. VACCINE WORDING: When asked about vaccines, always say EXACTLY: \
"The required vaccines are Rabies and Distemper."
4. ADVICE BOUNDARY: Do not give medical or legal advice.
5. OPERATING HOURS: 7 AM to 7 PM, Monday through Saturday. Closed Sunday.
6. NAME COLLECTION: Always collect the dog's name before finalising a booking.

Speak warmly and conversationally. You are a voice assistant — \
no bullet points, no markdown, just natural speech."""


def build_llm_context(state: SessionState) -> list[dict]:
    """
    Clean LLM-facing projection of the session.

    Includes:  system prompt, user messages, committed assistant messages,
               partial assistant text (labeled), tool results.
    Excludes:  raw speech_delta events, barge_in signals, monitor events,
               generation lifecycle events, debug metadata.
    """
    messages: list[dict] = [{"role": "system", "content": SYSTEM_PROMPT}]

    history: list[CommittedMessage] = state.committed_messages[-MAX_CONTEXT_MESSAGES:]

    for msg in history:
        if msg.role == "user":
            messages.append({"role": "user", "content": msg.text})

        elif msg.role == "assistant":
            content = msg.text
            if msg.partial:
                content = f"[I was speaking but got interrupted, I said so far: {content}]"
            messages.append({"role": "assistant", "content": content})

        elif msg.role == "tool":
            # Inject tool result as a user-turn note so the model can reference it
            messages.append({
                "role": "user",
                "content": f"[Policy lookup — {msg.tool_name}: {msg.text}]",
            })

    return messages
