"""
api/routes.py — REST + WebSocket поверх EngineController / PluginManager.

Эндпоинты (ТЗ, п.3):
  GET  /api/plugins               каталог плагинов: JSON Schema форм,
                                  required_capabilities, обнаруженные порты;
  GET  /api/status                состояние контроллера/движка;
  POST /api/test/start            запуск прогона (валидация TestSpecDTO);
  POST /api/test/stop             мягкая остановка (drain -> evt.finished);
  POST /api/test/reset            полный сброс движка и состояния UI;
  GET  /api/export/{run_id}       ?format=json|csv — скачивание отчёта;
  GET  /api/reports               индекс последних прогонов;
  WS   /ws/telemetry              поток событий IPC v1 в JSON
                                  ({type: "evt.snapshot"|"evt.state"|...}).

Модуль не создаёт singleton'ов: зависимости приходят из api.main (DI).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any, Final, Literal

from fastapi import APIRouter, Body, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response

from api.controller import EngineController, EngineError
from domain.ipc import (
    EVT_FINISHED,
    EVT_SNAPSHOT,
    EVT_STATE,
    PatternKind,
    TestMode,
    TestSpecDTO,
    to_dict,
)
from infrastructure.exporter import ReportNotFoundError
from infrastructure.plugin_manager import PluginManager
from plugins.base import DriverError

__all__ = ["create_router"]

_LOG: Final[logging.Logger] = logging.getLogger("wired.api")


def _spec_from_body(body: dict[str, Any]) -> TestSpecDTO:
    test = body.get("test") or {}
    try:
        mode = TestMode(test.get("mode", "loopback"))
        pattern = PatternKind(test.get("pattern", "prbs"))
        return TestSpecDTO(
            mode=mode,
            packet_size=int(test.get("packet_size", 64)),
            count=(int(test["count"]) if test.get("count") not in (None, "", 0) else None),
            duration_s=(float(test["duration"]) if test.get("duration") else None),
            timeout_ms=float(test.get("timeout_ms", 1000.0)),
            pattern=pattern,
            seed=int(test.get("seed", 0)),
            rate_limit_bps=(int(test["rate_limit_bps"]) if test.get("rate_limit_bps") else None),
            peer=test.get("peer") or None,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"некорректная спецификация теста: {exc}") from exc


def create_router(controller: EngineController, manager: PluginManager) -> APIRouter:
    router = APIRouter()

    # ------------------------- каталог / статус ------------------------- #
    @router.get("/api/plugins")
    async def get_plugins(refresh: bool = Query(default=False)) -> dict[str, Any]:
        """Плагины + их схемы + доступные порты + требуемые capabilities."""
        report = await manager.discover_devices(timeout_s=3.0 if refresh else 1.5)
        ports_by_kind: dict[str, list[dict[str, Any]]] = {}
        for port in report.to_dict()["ports"]:
            ports_by_kind.setdefault(port["kind"], []).append(port)
        plugins = [p.model_dump(mode="json") for p in manager.catalog()]
        for p in plugins:
            p["ports"] = ports_by_kind.get(p["kind"], [])
        return {
            "plugins": plugins,
            "load_errors": [e.to_dict() for e in manager.errors],
            "discovery": {"errors": report.to_dict()["errors"], "duration_ms": report.to_dict()["duration_ms"]},
        }

    @router.get("/api/status")
    async def get_status() -> dict[str, Any]:
        return controller.status_dict()

    # ------------------------- управление прогоном ------------------------- #
    @router.post("/api/test/start")
    async def test_start(body: dict[str, Any] = Body(...)) -> dict[str, Any]:
        plugin_id = str(body.get("plugin_id") or "")
        if not plugin_id:
            raise HTTPException(status_code=422, detail="требуется plugin_id")
        spec = _spec_from_body(body)
        try:
            return await controller.start(
                plugin_id=plugin_id,
                config=dict(body.get("config") or {}),
                test=spec,
                criteria=dict(body.get("criteria") or {}),
                telemetry_hz=float(body.get("telemetry_hz", 4.0)),
            )
        except EngineError as exc:
            raise HTTPException(status_code=409, detail=f"{exc.code}: {exc}") from exc
        except DriverError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @router.post("/api/test/stop")
    async def test_stop() -> dict[str, Any]:
        return await controller.stop()

    @router.post("/api/test/reset")
    async def test_reset() -> dict[str, Any]:
        return await controller.reset()

    # ------------------------- экспорт отчётов ------------------------- #
    @router.get("/api/reports")
    async def reports_index() -> list[dict[str, Any]]:
        return controller.exporter.list_runs()

    @router.get("/api/export/{run_id}")
    async def export_report(
        run_id: str,
        format: Literal["json", "csv"] = Query(default="json"),
    ) -> Response:
        try:
            if format == "csv":
                data = controller.exporter.to_csv_bytes(run_id)
                media = "text/csv; charset=utf-8"
            else:
                data = controller.exporter.to_json_bytes(run_id)
                media = "application/json; charset=utf-8"
        except ReportNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return Response(
            content=data,
            media_type=media,
            headers={"Content-Disposition": f'attachment; filename="report-{run_id}.{format}"'},
        )

    # ------------------------- WebSocket телеметрия ------------------------- #
    @router.websocket("/ws/telemetry")
    async def ws_telemetry(ws: WebSocket) -> None:
        await ws.accept()
        broadcaster = controller.broadcaster
        if broadcaster is None:
            # движок ещё не поднят — временный дрипер на время сессии не нужен;
            # отдаём status и крутимся на ping'ах клиента до появления канала.
            with contextlib.suppress(Exception):
                await ws.send_json({"type": "hello", "status": controller.status_dict()})
            with contextlib.suppress(Exception):
                while True:
                    await ws.receive_text()
            return

        sub = broadcaster.subscribe()
        try:
            await ws.send_json(
                {"type": "hello", "proto_version": 1, "status": controller.status_dict()}
            )
            recv_task: asyncio.Task[Any] = asyncio.create_task(ws.receive())
            send_task: asyncio.Task[Any] = asyncio.create_task(sub.get())
            while True:
                done, _ = await asyncio.wait(
                    {recv_task, send_task},
                    timeout=None,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if recv_task in done:
                    msg = recv_task.result()
                    if msg.get("type") == "websocket.disconnect":
                        break
                    # клиентские сообщения — keepalive/ping, содержательной нагрузки нет
                    recv_task = asyncio.create_task(ws.receive())
                if send_task in done:
                    event = send_task.result()
                    await ws.send_json(to_dict(event.payload) | {"type": event.kind, "run_id": event.run_id})
                    send_task = asyncio.create_task(sub.get())
        except WebSocketDisconnect:
            pass
        except Exception:  # noqa: BLE001 - соединение могло закрыться в любой момент
            _LOG.debug("ws сессия прервана", exc_info=True)
        finally:
            for task in (locals().get("recv_task"), locals().get("send_task")):
                if isinstance(task, asyncio.Task):
                    task.cancel()
            broadcaster.unsubscribe(sub)

    return router
