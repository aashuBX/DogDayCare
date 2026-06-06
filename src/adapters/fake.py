from __future__ import annotations
import asyncio
from typing import AsyncIterator
from .base import ModelAdapter


class FakeModelAdapter(ModelAdapter):
    """
    Deterministic fake model. No API key needed.
    Required by §11: demo and tests must run without an LLM.
    """

    RESPONSES: dict[str, str] = {
        "hours":      "We are open from 7 AM to 7 PM, Monday through Saturday. We are closed on Sundays!",
        "vaccine":    "The required vaccines are Rabies and Distemper.",
        "availab":    "We currently have openings for daycare Monday through Friday. Would you like to book a spot for your dog?",
        "book":       "I'd be happy to help! Could I get your email address and your dog's name to get the booking started?",
        "cat":        "Oh, I'm sorry! We only care for dogs here at Happy Paws. Can I help you with daycare or boarding for your dog?",
        "medical":    "I'm not able to give medical advice, but I'd be happy to help with daycare or boarding questions!",
        "default":    "Hi there! I'm Tony from Happy Paws Dog Daycare. How can I help you and your pup today?",
    }

    def __init__(self, word_delay: float = 0.08):
        self.word_delay = word_delay

    async def stream(self, messages: list[dict]) -> AsyncIterator[str]:
        # Skip tool-result injections ("[Policy lookup — ...") to find the real last user turn
        real_user_msgs = [
            m["content"] for m in messages
            if m["role"] == "user" and not m["content"].startswith("[Policy lookup")
        ]
        last_user = real_user_msgs[-1] if real_user_msgs else ""
        response = self._pick_response(last_user)
        for word in response.split():
            await asyncio.sleep(self.word_delay)
            yield word + " "

    def _pick_response(self, text: str) -> str:
        lower = text.lower()
        for key, response in self.RESPONSES.items():
            if key != "default" and key in lower:
                return response
        return self.RESPONSES["default"]
