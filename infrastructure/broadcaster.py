"""
infrastructure/broadcaster.py — мост tlm_q (spawn-ребёнок) -> WebSocket клиенты.

Архитектура (ТЗ, п.3 «фоновый дрипер»):
  * отдельный threading.Thread дрейнит multiprocessing.Queue tlm_q
    (блокирующий get с коротким таймаутом — CPU не жрёт);
  * в event loop родителя сообщения попадают строго через
    loop.call_soon_threadsafe — сам loop никогда не блокируется;
  * каждому подключённому WS соответствует собственный asyncio.Queue с
    политикой latest-wins для evt.snapshot (drop-oldest), поэтому медленный
    клиент не тормозит остальных и не забивает память;
  * частота рассылки снапшотов ограничена rate_hz (2..5 Гц по умолчанию);
    терминальные события (state/finished/error/ready/bye/pong) проходят
    без троттлинга.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
import time
from dataclasses import dataclass, field
from queue import Empty
from typing import Any, Callable, Final

from domain.ipc import EVT_SNAPSHOT, EvtSnapshot, Message, TelemetryQueue, to_dict

__all__ = ["TelemetryBroadcaster", "WiredSubscription"]

_LOG: Final[logging.Logger] = logging.getLogger("wired.broadcaster")


def _kind_of(msg: Any) -> str:
    """Строковый kind сообщения (evt.snapshot / cmd.start / ...)."""
    return getattr(type(msg), "kind", "") or getattr(msg, "kind", "")


def _is_snapshot(msg: Any) -> bool:
    return isinstance(msg, EvtSnapshot) or _kind_of(msg) == EVT_SNAPSHOT


@dataclass
class WiredSubscription:
    """Подписка одного WebSocket-клиента на поток событий.

    Внутри очереди лежат уже JSON-safe dict'ы (см. ``to_dict`` из domain.ipc):
    dataclass-сообщения IPC сериализуются напрямую через asdict/to_dict,
    никаких атрибутов вроде ``msg.payload`` не существует — событие и есть
    сообщение (EvtSnapshot.metrics — это MetricsSnapshot с .to_dict()).
    """

    queue: asyncio.Queue[dict[str, Any]] = field(default_factory=lambda: asyncio.Queue(maxsize=64))
    closed: bool = False

    def offer(self, payload: dict[str, Any]) -> None:
        """Вызывается ТОЛЬКО из loop (через call_soon_threadsafe)."""
        if self.closed:
            return
        if payload.get("type") == EVT_SNAPSHOT:
            # latest-wins: вытесняем самый старый незабранный снапшот
            while self.queue.qsize() >= self.queue.maxsize:
                with contextlib.suppress(asyncio.QueueEmpty):
                    self.queue.get_nowait()
        try:
            self.queue.put_nowait(payload)
        except asyncio.QueueFull:  # pragma: no cover - защита на всякий случай
            with contextlib.suppress(asyncio.QueueEmpty):
                self.queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                self.queue.put_nowait(payload)

    async def get(self) -> dict[str, Any]:
        return await self.queue.get()


class TelemetryBroadcaster:
    """Фоновый дрипер tlm_q -> подписки WS. Потокобезопасен publish/unpublish."""

    def __init__(
        self,
        tlm_q: TelemetryQueue,
        loop: asyncio.AbstractEventLoop,
        *,
        rate_hz: float = 4.0,
        drain_timeout: float = 0.1,
        on_message: Callable[[Message], None] | None = None,
    ) -> None:
        self._tlm_q = tlm_q
        self._loop = loop
        self._on_message = on_message
        self._min_interval = 1.0 / max(min(rate_hz, 10.0), 0.5)
        self._drain_timeout = drain_timeout
        self._subs: list[WiredSubscription] = []
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_snapshot_at = 0.0
        self.last_event_mono: float = time.monotonic()   # питает watchdog контроллера
        self.last_seq: int = 0
        self.received_events: int = 0
        self.dropped_snapshots: int = 0

    # ------------------------- жизненный цикл ------------------------- #
    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._drain_forever, name="tlm-dripper", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
        for sub in list(self._subs):
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._close_sub, sub)
        self._subs.clear()

    @staticmethod
    def _close_sub(sub: WiredSubscription) -> None:
        sub.closed = True

    # ------------------------- подписки ------------------------- #
    def subscribe(self) -> WiredSubscription:
        sub = WiredSubscription()
        self._subs.append(sub)
        return sub

    def unsubscribe(self, sub: WiredSubscription) -> None:
        with contextlib.suppress(ValueError):
            self._subs.remove(sub)
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._close_sub, sub)

    @property
    def client_count(self) -> int:
        return len(self._subs)

    # ------------------------- дрипер ------------------------- #
    def _drain_forever(self) -> None:
        while not self._stop.is_set():
            try:
                msg = self._tlm_q.get(timeout=self._drain_timeout)
            except Empty:
                continue
            except (EOFError, OSError):
                _LOG.info("tlm_q закрыта, дрипер останавливается")
                break
            self.last_event_mono = time.monotonic()
            self.received_events += 1
            snapshot = _is_snapshot(msg)
            if snapshot:
                now = time.monotonic()
                if now - self._last_snapshot_at < self._min_interval:
                    self.dropped_snapshots += 1
                    continue
                self._last_snapshot_at = now
                self.last_seq = getattr(msg, "seq", self.last_seq)
            try:
                payload = to_dict(msg)  # dataclass IPC -> JSON-safe dict (asdict + MetricsSnapshot.to_dict)
            except TypeError:  # pragma: no cover - защита от мусора в очереди
                _LOG.warning("неизвестный объект в tlm_q: %r", type(msg))
                continue
            cb = self._on_message

            def _deliver(payload: dict[str, Any] = payload, msg: Message = msg) -> None:
                if cb is not None:
                    with contextlib.suppress(Exception):
                        cb(msg)  # контроллер: evt.ready/state/finished
                self._publish(payload)  # подписки WS

            with contextlib.suppress(RuntimeError):  # loop уже закрыт при выходе
                self._loop.call_soon_threadsafe(_deliver)

    def _publish(self, payload: dict[str, Any]) -> None:
        for sub in tuple(self._subs):
            sub.offer(payload)

    # ------------------------- диагностика ------------------------- #
    def stats(self) -> dict[str, Any]:
        return {
            "clients": self.client_count,
            "received": self.received_events,
            "dropped_snapshots": self.dropped_snapshots,
            "age_s": round(time.monotonic() - self.last_event_mono, 3),
            "rate_hz": round(1.0 / self._min_interval, 2),
        }
