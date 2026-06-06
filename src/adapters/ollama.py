from __future__ import annotations
import json
from typing import AsyncIterator

try:
    import aiohttp
    _AIOHTTP_AVAILABLE = True
except ImportError:
    _AIOHTTP_AVAILABLE = False

from .base import ModelAdapter


class OllamaAdapter(ModelAdapter):
    """
    Free, local, open-source LLM via Ollama.
    Setup: brew install ollama && ollama pull llama3.2:3b && ollama serve
    """

    def __init__(
        self,
        model: str = "llama3.2:3b",
        base_url: str = "http://localhost:11434",
    ):
        if not _AIOHTTP_AVAILABLE:
            raise RuntimeError("aiohttp is required for OllamaAdapter: pip install aiohttp")
        self.model = model
        self.base_url = base_url

    async def stream(self, messages: list[dict]) -> AsyncIterator[str]:
        import aiohttp as _aiohttp
        async with _aiohttp.ClientSession() as session:
            async with session.post(
                f"{self.base_url}/api/chat",
                json={"model": self.model, "messages": messages, "stream": True},
                timeout=_aiohttp.ClientTimeout(total=60),
            ) as resp:
                resp.raise_for_status()
                async for raw_line in resp.content:
                    line = raw_line.strip()
                    if not line:
                        continue
                    try:
                        chunk = json.loads(line)
                        if content := chunk.get("message", {}).get("content"):
                            yield content
                    except json.JSONDecodeError:
                        continue
