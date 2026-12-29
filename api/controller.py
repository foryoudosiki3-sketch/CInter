"""
api/controller.py — жизненный цикл engine-процесса (spawn) + watchdog.

Обязанности (ТЗ, п.3):
  * запуск domain/engine.py в отдельном процессе spawn с двумя
    multiprocessing.Queue (cmd_q -> engine, tlm_q <- engine);
  * валидация PROTO_VERSION по evt.ready (E_PROTO / E_TIMEOUT);
  * трансляция REST-команд в cmd_q (start/stop/reset/ping);
  * watchdog: нет телеметрии > 3 с в состоянии RUNNING -> cmd.ping;
    ping не помог (зависание) -> принудительный перезапуск движка с
    экспоненциальным backoff (1с, 2с, 4с ... до max_restarts);
  * evt.finished.report сохраняется через ReportExporter (JSON/CSV экспорт).

Broadcaster (threading.Thread-дрипер tlm_q) поднимается здесь же: у
контроллера единственный владелец очередей IPC.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import multiprocessing as mp
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from domain.ipc import (
    EVT_BYE,
    EVT_ERROR,
    EVT_FINISHED,
    EVT_READY,
    EVT_SNAPSHOT,
    EVT_STATE,
    Message,
    PROTO_VERSION,
    TestSpecDTO,
)
from infrastructure.broadcaster import TelemetryBroadcaster
from infrastructure.exporter import ReportExporter
from plugins.base import DriverError

__all__ = ["ControllerState", "EngineController", "EngineError"]

_LOG: Final[logging.Logger] = logging.getLogger("wired.controller")
_CTX: Final = mp.get_context("spawn")


class EngineError(DriverError):
    """Ошибка уровня контроллера (движок не запущен/протокол/зависание)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass
class ControllerState:
    phase: str = "IDLE"           # IDLE | STARTING | RUNNING | STOPPING | CRASHED
    run_id: str | None = None
    plugin_id: str | None = None
    last_verdict: str | None = None
    last_report_run_id: str | None = None
    restarts: int = 0
    started_at: float | None = None
    ready: bool = False
    ready_info: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


class EngineController:
    """Владелец spawn-процесса движка, очередей IPC и broadcaster'а."""

    def __init__(
        self,
        *,
        reports_dir: str | Path = "reports",
        snapshot_rate_hz: float = 4.0,
        watchdog_timeout_s: float = 3.0,
        ping_grace_s: float = 3.0,
        max_restarts: int = 5,
        backoff_base_s: float = 1.0,
        ready_timeout_s: float = 10.0,
    ) -> None:
        self._exporter = ReportExporter(reports_dir)
        self._rate_hz = snapshot_rate_hz
        self._watchdog_timeout = watchdog_timeout_s
        self._ping_grace = ping_grace_s
        self._max_restarts = max_restarts
        self._backoff_base = backoff_base_s
        self._ready_timeout = ready_timeout_s

        self.state = ControllerState()
        self._proc: mp.process.BaseProcess | None = None
        self._cmd_q: Any = None
        self._tlm_q: Any = None
        self._broadcaster: TelemetryBroadcaster | None = None
        self._watchdog_task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self._last_spec: TestSpecDTO | None = None
        self._stopping_requested = False
        self._loop: asyncio.AbstractEventLoop | None = None

    # ------------------------- свойства ------------------------- #
    @property
    def exporter(self) -> ReportExporter:
        return self._exporter

    @property
    def broadcaster(self) -> TelemetryBroadcaster | None:
        return self._broadcaster

    @property
    def is_running(self) -> bool:
        return self._proc is not None and self._proc.is_alive()

    def status_dict(self) -> dict[str, Any]:
        alive = self.is_running
        return {
            "phase": self.state.phase,
            "run_id": self.state.run_id,
            "plugin_id": self.state.plugin_id,
            "engine_alive": alive,
            "proto_version": PROTO_VERSION,
            "ready": self.state.ready,
            "restarts": self.state.restarts,
            "last_verdict": self.state.last_verdict,
            "last_report_run_id": self.state.last_report_run_id,
            "error": self.state.error,
            "watchdog_age_s": (
                round(time.monotonic() - self._broadcaster.last_event_mono, 2)
                if self._broadcaster is not None
                else None
            ),
            "broadcaster": self._broadcaster.stats() if self._broadcaster else None,
        }

    # ------------------------- жизненный цикл ------------------------- #
    async def start(self, spec: TestSpecDTO) -> dict[str, Any]:
        """Запуск (или перезапуск) движка и прогона по спецификации."""
        async with self._lock:
            self._loop = asyncio.get_running_loop()
            await self._terminate_locked(timeout=3.0)
            self._spawn_engine()
            self._last_spec = spec
            self._stopping_requested = False
            self.state = ControllerState(
                phase="STARTING",
                plugin_id=spec.plugin_id,
                run_id=spec.run_id,
                last_report_run_id=self.state.last_report_run_id,
                restarts=self.state.restarts,
            )
            try:
                await self._wait_ready()
            except EngineError:
                await self._terminate_locked(timeout=2.0)
                self.state.phase = "CRASHED"
                raise
            self._send({"type": "start", "spec": spec.model_dump(mode="json")})
            self.state.phase = "RUNNING"
            self.state.started_at = time.monotonic()
            self._watchdog_start()
            _LOG.info("прогон %s запущен (%s)", spec.run_id, spec.plugin_id)
            return {"run_id": spec.run_id, "state": self.state.phase}

    def _spawn_engine(self) -> None:
        self._close_channels()
        self._cmd_q = _CTX.Queue()
        self._tlm_q = _CTX.Queue()
        assert self._loop is not None
        self._broadcaster = TelemetryBroadcaster(
            self._tlm_q, self._loop, rate_hz=self._rate_hz
        )
        self._broadcaster.start()
        self._proc = _CTX.Process(
            target=_engine_entrypoint,
            args=(self._cmd_q, self._tlm_q),
            name="wired-engine",
            daemon=True,
        )
        self._proc.start()
        _LOG.info("engine-процесс поднят, pid=%s", self._proc.pid)

    async def _wait_ready(self) -> None:
        deadline = time.monotonic() + self._ready_timeout
        while time.monotonic() < deadline:
            msg = await asyncio.to_thread(self._next_message, 0.2)
            if msg is None:
                if self._proc is not None and not self._proc.is_alive():
                    raise EngineError("E_ENGINE_EXIT", "движок завершился до evt.ready")
                continue
            self._dispatch(msg)
            if msg.type == EVT_READY:
                info: dict[str, Any] = msg.payload.to_dict()
                if info.get("proto_version") != PROTO_VERSION:
                    raise EngineError(
                        "E_PROTO",
                        f"несовместимый протокол: engine={info.get('proto_version')}, "
                        f"controller={PROTO_VERSION}",
                    )
                self.state.ready = True
                self.state.ready_info = info
                return
        raise EngineError("E_TIMEOUT", "evt.ready не получен за отведённое время")

    async def stop(self) -> dict[str, Any]:
        async with self._lock:
            if not self.is_running:
                return {"state": self.state.phase, "detail": "движок не запущен"}
            self._stopping_requested = True
            self.state.phase = "STOPPING"
            self._send({"type": "stop"})
            return {"state": self.state.phase}

    async def reset(self) -> dict[str, Any]:
        """Полный сброс: остановить движок, очистить состояние (отчёты живут)."""
        async with self._lock:
            self._stopping_requested = True
            await self._terminate_locked(timeout=3.0)
            self._watchdog_stop()
            self.state = ControllerState(last_report_run_id=self.state.last_report_run_id)
            self._last_spec = None
            _LOG.info("сброс выполнен")
            return {"state": self.state.phase}

    async def shutdown(self) -> None:
        async with self._lock:
            self._stopping_requested = True
            self._watchdog_stop()
            await self._terminate_locked(timeout=3.0)

    async def _terminate_locked(self, timeout: float) -> None:
        proc, self._proc = self._proc, None
        if proc is not None and proc.is_alive():
            proc.terminate()
            await asyncio.to_thread(proc.join, timeout)
            if proc.is_alive():  # pragma: no cover - крайний случай
                proc.kill()
                await asyncio.to_thread(proc.join, 1.0)
        bc, self._broadcaster = self._broadcaster, None
        if bc is not None:
            await asyncio.to_thread(bc.stop)
        self._close_channels()

    def _close_channels(self) -> None:
        for attr in ("_cmd_q", "_tlm_q"):
            q = getattr(self, attr)
            if q is not None:
                with contextlib.suppress(Exception):
                    q.close()
                    q.join_thread()
                setattr(self, attr, None)

    # ------------------------- команды ------------------------- #
    def _send(self, payload: dict[str, Any]) -> None:
        if self._cmd_q is None:
            raise EngineError("E_NOT_RUNNING", "канал команд закрыт")
        self._cmd_q.put(payload)

    def ping_now(self) -> None:
        if self.is_running:
            self._send({"type": "ping"})

    # ------------------------- watchdog ------------------------- #
    def _watchdog_start(self) -> None:
        if self._watchdog_task is not None and not self._watchdog_task.done():
            return
        self._watchdog_task = asyncio.create_task(
            self._watchdog_loop(), name="engine-watchdog"
        )

    def _watchdog_stop(self) -> None:
        task, self._watchdog_task = self._watchdog_task, None
        if task is not None:
            task.cancel()

    async def _watchdog_loop(self) -> None:
        ping_sent_at: float | None = None
        while True:
            await asyncio.sleep(0.5)
            try:
                if self._proc is None or not self._is_active():
                    ping_sent_at = None
                    continue
                if not self.is_running:
                    await self._handle_crash("engine-процесс мёртв")
                    return
                age = (
                    time.monotonic() - self._broadcaster.last_event_mono
                    if self._broadcaster is not None
                    else 0.0
                )
                if age > self._watchdog_timeout:
                    if ping_sent_at is None:
                        _LOG.warning(
                            "watchdog: телеметрия молчит %.1f с, шлю cmd.ping", age
                        )
                        self._send({"type": "ping"})
                        ping_sent_at = time.monotonic()
                    elif time.monotonic() - ping_sent_at > self._ping_grace:
                        await self._handle_crash(
                            f"зависание: нет событий {age:.1f} с, ping без ответа"
                        )
                        return
                else:
                    ping_sent_at = None
            except Exception:  # noqa: BLE001 - watchdog не должен умирать тихо
                _LOG.exception("watchdog: необработанная ошибка цикла")

    def _is_active(self) -> bool:
        return self.state.phase in ("STARTING", "RUNNING", "STOPPING")

    async def _handle_crash(self, reason: str) -> None:
        _LOG.error("watchdog: %s -> перезапуск с backoff", reason)
        self.state.error = reason
        if self.state.restarts >= self._max_restarts:
            self.state.phase = "CRASHED"
            _LOG.error("лимит перезапусков (%d) исчерпан", self._max_restarts)
            await self._terminate_locked(timeout=2.0)
            return
        self.state.restarts += 1
        backoff = min(self._backoff_base * (2 ** (self.state.restarts - 1)), 30.0)
        spec = self._last_spec
        await self._terminate_locked(timeout=2.0)
        self.state.phase = "IDLE"
        if spec is not None and not self._stopping_requested:
            await asyncio.sleep(backoff)
            try:
                await self.start(spec)
            except EngineError as exc:
                self.state.phase = "CRASHED"
                self.state.error = str(exc)

    # ------------------------- приём событий ------------------------- #
    def _next_message(self, timeout: float) -> Message | None:
        """Один блокирующий шаг выборки tlm_q (вызывается из to_thread)."""
        if self._tlm_q is None:
            return None
        try:
            return self._tlm_q.get(timeout=timeout)
        except Exception:  # queue.Empty / закрытая очередь
            return None

    def _dispatch(self, msg: Message) -> None:
        match msg.type:
            case EVT_READY:
                self.state.ready = True
            case EVT_STATE:
                value = getattr(msg.payload, "state", None)
                if value == "running":
                    self.state.phase = "RUNNING"
                elif value == "stopping":
                    self.state.phase = "STOPPING"
                elif value == "idle":
                    self.state.phase = "IDLE"
            case EVT_FINISHED:
                report: dict[str, Any] = msg.payload.report or {}
                run_id = str(report.get("meta", {}).get("run_id") or msg.run_id or "unknown")
                verdict = str((report.get("metrics") or {}).get("verdict"))
                try:
                    self._exporter.save(run_id, report)
                    self.state.last_report_run_id = run_id
                except OSError as exc:  # pragma: no cover
                    _LOG.error("не удалось сохранить отчёт %s: %r", run_id, exc)
                self.state.last_verdict = verdict
                self.state.phase = "IDLE"
                self._stopping_requested = False
                _LOG.info("прогон %s завершён: %s", run_id, verdict)
            case EVT_ERROR:
                code = getattr(msg.payload, "code", "?")
                detail = getattr(msg.payload, "detail", "")
                self.state.error = f"{code}: {detail}"
                _LOG.error("событие ошибки от движка: %s %s", code, detail)
            case EVT_SNAPSHOT:
                pass
            case EVT_BYE:
                _LOG.info("движок корректно завершился (evt.bye)")

    # ------------------------- хелперы ------------------------- #
    @staticmethod
    def new_run_id() -> str:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        return f"{stamp}-{uuid.uuid4().hex[:8]}"


def _engine_entrypoint(cmd_q: Any, tlm_q: Any) -> None:
    """Точка входа spawn-процесса: логгирование + event loop domain.engine.main."""
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [engine:{os.getpid()}] %(levelname)s %(name)s: %(message)s",
    )
    from domain.engine import main as engine_main

    engine_main(cmd_q, tlm_q)
