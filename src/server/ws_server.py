from __future__ import annotations

import json
import uuid
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from ..core.event_log import EventLog
from ..core.session_manager import SessionManager
from ..adapters.fake import FakeModelAdapter
from ..adapters.ollama import OllamaAdapter

STATIC_DIR = Path(__file__).parent / "static"
DB_PATH = os.environ.get("TONY_DB", "tony.db")
USE_OLLAMA = os.environ.get("TONY_OLLAMA", "0") == "1"
OLLAMA_MODEL = os.environ.get("TONY_OLLAMA_MODEL", "llama3.2:3b")


@asynccontextmanager
async def lifespan(app: FastAPI):
    event_log = EventLog(DB_PATH)
    await event_log.init()

    if USE_OLLAMA:
        adapter = OllamaAdapter(model=OLLAMA_MODEL)
        print(f"[tony] Using Ollama model: {OLLAMA_MODEL}")
    else:
        adapter = FakeModelAdapter()
        print("[tony] Using FakeModelAdapter (set TONY_OLLAMA=1 for real LLM)")

    app.state.session_manager = SessionManager(event_log, adapter)
    print(f"[tony] Ready — DB: {DB_PATH}")
    yield


app = FastAPI(title="Tony — Dog Daycare Assistant", lifespan=lifespan)


@app.get("/")
async def index() -> HTMLResponse:
    html = (STATIC_DIR / "index.html").read_text()
    return HTMLResponse(html)


@app.get("/sessions")
async def list_sessions():
    sm: SessionManager = app.state.session_manager
    return {"sessions": sm.active_session_ids()}


@app.websocket("/ws/{session_id}")
async def websocket_endpoint(websocket: WebSocket, session_id: str):
    await websocket.accept()
    sm: SessionManager = app.state.session_manager

    async def ws_send(event_dict: dict) -> None:
        try:
            await websocket.send_text(json.dumps(event_dict))
        except Exception:
            pass

    # Resume existing session or start fresh
    exists = await sm.event_log.session_exists(session_id)
    if exists:
        runtime = await sm.resume_session(session_id, ws_send)
    else:
        runtime = await sm.create_session(session_id, ws_send)

    if runtime is None:
        await websocket.close(code=4404, reason="session not found")
        return

    try:
        while True:
            raw = await websocket.receive_text()
            msg = json.loads(raw)

            if msg.get("type") == "user_message":
                text = msg.get("text", "").strip()
                if text:
                    await runtime.send_user_message(text)

    except WebSocketDisconnect:
        # Client gone — detach ws_send but keep session alive in memory
        runtime.ws_send = _noop_send


async def _noop_send(event: dict) -> None:
    pass
