"""
plugins/mock_driver.py — виртуальный драйвер для отладки без железа.

Эмулирует канал связи с настраиваемыми дефектами (ТЗ, п.2.2 / критерий
приёмки №4): задержка latency_ms, вероятность потери drop_rate и искажение
байтов corrupt_rate. Ответы отдаются из внутреннего loopback-буфера с
задержкой, поэтому движок корректно считает RTT (~2*latency_ms).

Дисциплина mock-канала (важно для честного RTT в LOOPBACK):
  * ``_send()`` засчитывает дефекты и помещает кадр в «линию передачи»,
    затем коротко уступает цикл (sleep(0)) — этого достаточно, чтобы
    движок успел зарегистрировать sent_at(seq) ДО того, как ответ станет
    доступен в RX-очереди. Если вместо уступа спать полную latency_ms,
    TX-цикл растягивается, ответ arrives раньше регистрации seq и все
    RTT-выборки теряются (rtt_avg = None при rx_packets == tx_packets).
  * реальная задержка propagation добавляется к моменту ready_ts кадра;
    ``_receive()`` выдаёт кадр только когда ready_ts наступил, поэтому
    измеренный движком RTT ≈ 2*latency_ms + jitter;
  * ``_receive()`` при пустой/неготовой очереди честно ждёт до timeout
    (wait_for), а не возвращает b"" мгновенно.
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Any, ClassVar, Final

from pydantic import Field

from domain.metrics import LinkBudget
from plugins.base import (
    BaseInterfaceConfig,
    BaseInterfaceDriver,
    DriverCapabilities,
    InterfaceKind,
    PortInfo,
    PortTransport,
)

__all__ = ["MockConfig", "MockDriver"]

_VIRTUAL_DEVICE: Final[str] = "mock://virtual"


class MockConfig(BaseInterfaceConfig):
    """Параметры виртуального канала."""

    device: str | None = Field(
        default=_VIRTUAL_DEVICE,
        description="Имя виртуального канала (произвольное).",
        json_schema_extra={"ui:widget": "text", "ui:order": 0},
    )
    latency_ms: float = Field(
        default=1.0,
        ge=0.0,
        le=5000.0,
        description="Базовая задержка в одну сторону, мс (RTT ~ 2*latency).",
        json_schema_extra={"ui:widget": "number", "ui:order": 10},
    )
    latency_jitter_ms: float = Field(
        default=0.3,
        ge=0.0,
        le=100.0,
        description="Случайный разброс задержки +/- jitter, мс.",
        json_schema_extra={"ui:widget": "number", "ui:order": 11},
    )
    drop_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Вероятность потери пакета (0..1), ответ не вернётся.",
        json_schema_extra={"ui:widget": "number", "ui:order": 12},
    )
    corrupt_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Вероятность искажения одного случайного байта в ответе.",
        json_schema_extra={"ui:widget": "number", "ui:order": 13},
    )
    line_bitrate_bps: int = Field(
        default=1_152_000,
        ge=1,
        le=1_000_000_000,
        description="Номинальная ёмкость виртуального канала, бит/с (для utilization).",
        json_schema_extra={"ui:widget": "number", "ui:order": 14},
    )


class MockDriver(BaseInterfaceDriver[MockConfig]):
    """In-memory эмулятор последовательного канала (TX -> задержка -> RX)."""

    plugin_id: ClassVar[str] = "mock"
    display_name: ClassVar[str] = "Mock (виртуальный канал)"
    kind: ClassVar[InterfaceKind] = InterfaceKind.MOCK
    description: ClassVar[str] = (
        "Виртуальный драйвер без железа: задержка, потери и искажения настраиваются."
    )
    config_model: ClassVar[type[BaseInterfaceConfig]] = MockConfig
    capabilities: ClassVar[DriverCapabilities] = DriverCapabilities(
        full_duplex=True,
        supports_loopback=True,
        supports_echo=True,
        supports_stream=True,
        supports_live_reconfigure=False,
        needs_exclusive_access=False,
        max_payload_bytes=65535,
        bitrate_presets=(9600, 115200, 1_000_000, 10_000_000),
        required_capabilities=(),
        notes="Только для отладки UI/движка; метрики синтетические.",
    )

    def __init__(self, config: MockConfig) -> None:
        super().__init__(config)
        self._rx: asyncio.Queue[tuple[float, bytes]] = asyncio.Queue()
        self._rng = random.Random()
        self._sent_frames = 0
        self._dropped = 0
        self._corrupted = 0

    # ---------------------------- discovery ---------------------------- #
    @classmethod
    async def discover(cls) -> tuple[PortInfo, ...]:
        return (
            PortInfo(
                device=_VIRTUAL_DEVICE,
                label="Virtual mock channel",
                kind=InterfaceKind.MOCK,
                transport=PortTransport.VIRTUAL,
                details={"note": "работает без физического оборудования"},
            ),
        )

    # ---------------------------- lifecycle ---------------------------- #
    async def _open(self) -> None:
        self._rx = asyncio.Queue()
        self._rng = random.Random()
        self._sent_frames = 0
        self._dropped = 0
        self._corrupted = 0
        self._log.info(
            "mock-канал открыт: latency=%.2f+/-%.2f мс drop=%.3f corrupt=%.3f",
            self._config.latency_ms,
            self._config.latency_jitter_ms,
            self._config.drop_rate,
            self._config.corrupt_rate,
        )

    async def _close(self) -> None:
        self._drain_rx()

    def _drain_rx(self) -> None:
        while True:
            try:
                self._rx.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def _send(self, payload: bytes) -> int:
        cfg = self._config
        self._sent_frames += 1

        if cfg.drop_rate > 0.0 and self._rng.random() < cfg.drop_rate:
            self._dropped += 1
            return len(payload)  # «железо приняло», но в линию кадр не ушёл

        frame = bytearray(payload)
        if cfg.corrupt_rate > 0.0 and frame and self._rng.random() < cfg.corrupt_rate:
            idx = self._rng.randrange(len(frame))
            frame[idx] ^= 1 << self._rng.randrange(8)
            self._corrupted += 1

        # Задержка propagation учитывается меткой ready_ts, а НЕ сном здесь:
        # send() обязан вернуться немедленно (после yield control loop),
        # иначе движок зарегистрирует sent_at(seq) позже прибытия ответа.
        delay = cfg.latency_ms / 1000.0
        if cfg.latency_jitter_ms > 0.0:
            delay += self._rng.uniform(-cfg.latency_jitter_ms, cfg.latency_jitter_ms) / 1000.0
        ready_ts = time.monotonic() + max(delay, 0.0)
        self._rx.put_nowait((ready_ts, bytes(frame)))
        await asyncio.sleep(0)  # отдаём цикл: pending[seq] успеет заполниться
        return len(payload)

    async def _receive(self, timeout: float) -> bytes:
        """Выдаёт только «дошедшие» кадры; ожидание — строго до timeout."""
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            wait_s = deadline - time.monotonic()
            if wait_s <= 0.0:
                return b""
            try:
                ready_ts, frame = await asyncio.wait_for(self._rx.get(), wait_s)
            except TimeoutError:
                return b""
            remaining = ready_ts - time.monotonic()
            if remaining <= 0.0:
                return frame
            # Кадр ещё «в линии»: ждём остаток задержки, затем возвращаем.
            # Очередь на время ожидания временно освобождается (FIFO сохраняется).
            await asyncio.sleep(remaining)
            return frame

    async def purge(self) -> None:
        self._drain_rx()

    # ---------------------------- budget/diag --------------------------- #
    def link_budget(self) -> LinkBudget | None:
        return LinkBudget(
            line_bitrate_bps=float(self._config.line_bitrate_bps),
            bits_per_byte=10.0,  # как UART 8N1, чтобы utilization был осмысленным
            half_duplex=False,
        )

    def diagnostics(self) -> dict[str, Any]:
        base: dict[str, Any] = dict(super().diagnostics())
        base.update(
            {
                "latency_ms": self._config.latency_ms,
                "drop_rate": self._config.drop_rate,
                "corrupt_rate": self._config.corrupt_rate,
                "emulated_sent": self._sent_frames,
                "emulated_dropped": self._dropped,
                "emulated_corrupted": self._corrupted,
            }
        )
        return base
