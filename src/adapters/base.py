from abc import ABC, abstractmethod
from typing import AsyncIterator


class ModelAdapter(ABC):
    """Swappable model backend. Runtime never touches the concrete type."""

    @abstractmethod
    async def stream(self, messages: list[dict]) -> AsyncIterator[str]:
        """Yield text chunks one at a time. Must be cancellable."""
        ...
