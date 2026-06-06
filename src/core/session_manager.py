from __future__ import annotations
from .event_log import EventLog
from .runtime import SessionRuntime, WsSend
from ..adapters.base import ModelAdapter


class SessionManager:
    """
    Creates and looks up per-session runtimes.
    Key invariant: sessions never share queue, state, or task handles.
    """

    def __init__(self, event_log: EventLog, model_adapter: ModelAdapter):
        self.event_log = event_log
        self.model_adapter = model_adapter
        self._sessions: dict[str, SessionRuntime] = {}

    async def create_session(self, session_id: str, ws_send: WsSend) -> SessionRuntime:
        runtime = SessionRuntime(
            session_id=session_id,
            event_log=self.event_log,
            model_adapter=self.model_adapter,
            ws_send=ws_send,
        )
        await runtime.start(recover=False)
        self._sessions[session_id] = runtime
        return runtime

    async def resume_session(self, session_id: str, ws_send: WsSend) -> SessionRuntime | None:
        """Reconnect client to an existing session, or reload from log."""
        if not await self.event_log.session_exists(session_id):
            return None

        # Session already alive in memory — just update the ws_send endpoint
        if session_id in self._sessions:
            rt = self._sessions[session_id]
            rt.ws_send = ws_send
            return rt

        # Session exists on disk but not in memory — recover from log
        runtime = SessionRuntime(
            session_id=session_id,
            event_log=self.event_log,
            model_adapter=self.model_adapter,
            ws_send=ws_send,
        )
        await runtime.start(recover=True)
        self._sessions[session_id] = runtime
        return runtime

    def get(self, session_id: str) -> SessionRuntime | None:
        return self._sessions.get(session_id)

    async def close_session(self, session_id: str) -> None:
        rt = self._sessions.pop(session_id, None)
        if rt:
            await rt.close()

    def active_session_ids(self) -> list[str]:
        return list(self._sessions.keys())
