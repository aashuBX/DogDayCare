"""Entry point: uvicorn main:app"""
import uvicorn
from src.server.ws_server import app  # noqa: F401 — imported for uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info",
    )
