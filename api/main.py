"""
api/main.py — FastAPI-приложение (Composition Root) Wired Interface Tester.

Собирает зависимости: PluginManager (каталог/схемы/порты) + EngineController
(spawn-движок, watchdog, экспорт отчётов) + TelemetryBroadcaster (внутри
контроллера). Раздаёт автономную статику из static/ (без CDN).

Запуск на Pi:  uvicorn api.main:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Final

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from api.controller import EngineController
from api.routes import create_router
from infrastructure.plugin_manager import default_manager

__all__ = ["app", "create_app", "STATIC_DIR"]

_LOG: Final[logging.Logger] = logging.getLogger("wired.api.main")

STATIC_DIR: Final[Path] = Path(__file__).resolve().parent.parent / "static"


def create_app(
    *,
    reports_dir: str | Path | None = None,
    controller: EngineController | None = None,
) -> FastAPI:
    manager = default_manager()

    ctl = controller or EngineController(
        reports_dir=reports_dir or Path(__file__).resolve().parent.parent / "reports",
        snapshot_rate_hz=4.0,
        watchdog_timeout_s=3.0,
        ping_grace_s=3.0,
        max_restarts=5,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        report = manager.load()
        _LOG.info(
            "плагины: %s; ошибок загрузки: %d",
            ", ".join(report.loaded) or "—", len(report.errors),
        )
        try:
            yield
        finally:
            await ctl.shutdown()

    app = FastAPI(title="Wired Interface Tester", version="1.0.0", lifespan=lifespan)
    app.state.controller = ctl
    app.state.manager = manager
    app.include_router(create_router(ctl, manager))

    if STATIC_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

        @app.get("/", include_in_schema=False)
        async def index() -> FileResponse:
            return FileResponse(STATIC_DIR / "index.html")

        @app.get("/favicon.ico", include_in_schema=False)
        async def favicon() -> JSONResponse:
            return JSONResponse({}, status_code=204)
    else:  # pragma: no cover - статика обязательна в поставке
        @app.get("/", include_in_schema=False)
        async def index_fallback() -> dict[str, str]:
            return {"detail": "static/ отсутствует"}

    return app


app = create_app()
