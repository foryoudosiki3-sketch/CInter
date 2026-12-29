"""
plugins/can_driver.py — базовый плагин SocketCAN (python-can).

Транспорт «сырых байт» поверх CAN-интерфейса (can0): payload фрейма
движка режется на канальные кадры <= 8 (CAN 2.0) или <= 64 (CAN FD)
байт и собирается обратно потоковым парсером domain/framer.py.

Требования ОС: интерфейс поднят (`ip link set can0 type can bitrate ...`).
Для поднятия/настройки интерфейса из приложения нужны привилегии —
плагин объявляет CAP_NET_ADMIN / CAP_NET_RAW в required_capabilities
(в systemd unit — AmbientCapabilities).

Импорт python-can защищён: без библиотеки плагин не регистрируется,
но приложение стартует.
"""

from __future__ import annotations

import asyncio
import glob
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
    TransportIOError,
)

try:  # защищённый импорт: приложение живёт и без python-can
    import can
except Exception:  # pragma: no cover
    can = None  # type: ignore[assignment]

__all__ = ["CanConfig", "CanDriver"]

_CAN_GLOBS: Final[tuple[str, ...]] = ("/sys/class/net/can*", "/sys/class/net/slcan*")
_CAPS: Final[tuple[str, ...]] = ("CAP_NET_ADMIN", "CAP_NET_RAW")


class CanConfig(BaseInterfaceConfig):
    """Параметры SocketCAN."""

    device: str | None = Field(
        default=None,
        description="CAN-интерфейс (can0, vcan0). Пусто — первый обнаруженный.",
        json_schema_extra={"ui:widget": "device-select", "ui:order": 0},
    )
    bitrate: int = Field(
        default=500_000,
        ge=1_000,
        le=1_000_000,
        description="Номинальная скорость шины, бит/с (для LinkBudget/utilization).",
        json_schema_extra={"ui:widget": "select", "ui:options": [125000, 250000, 500000, 1000000], "ui:order": 10},
    )
    fd: bool = Field(
        default=False,
        description="CAN FD (до 64 байт данных в кадре).",
        json_schema_extra={"ui:widget": "checkbox", "ui:order": 11},
    )
    arbitration_id: int = Field(
        default=0x123,
        ge=0,
        le=0x1FFFFFFF,
        description="Arbitration ID для передачи.",
        json_schema_extra={"ui:widget": "number", "ui:order": 12},
    )
    receive_filters: list[int] = Field(
        default_factory=list,
        description="Список разрешённых ID приёмника (пусто — принимать все).",
        json_schema_extra={"ui:widget": "tags", "ui:order": 13},
    )


def _discover_sync() -> tuple[PortInfo, ...]:
    found: list[PortInfo] = []
    for pattern in _CAN_GLOBS:
        for path in sorted(glob.glob(pattern)):
            iface = path.rsplit("/", 1)[-1]
            state = ""
            try:
                with open(f"{path}/operstate", encoding="utf-8") as fh:
                    state = fh.read().strip()
            except OSError:
                pass
            found.append(
                PortInfo(
                    device=iface,
                    label=f"{iface} ({state or 'down'})",
                    kind=InterfaceKind.CAN,
                    transport=PortTransport.BUILTIN,
                    required_capabilities=_CAPS,
                    details=("via", "sysfs"),
                )
            )
    return tuple(found)


class CanDriver(BaseInterfaceDriver[CanConfig]):
    """SocketCAN через python-can (bus.send / bus.recv)."""

    plugin_id: ClassVar[str] = "can"
    display_name: ClassVar[str] = "CAN (SocketCAN)"
    kind: ClassVar[InterfaceKind] = InterfaceKind.CAN
    description: ClassVar[str] = "SocketCAN (python-can): CAN 2.0B / CAN FD, интерфейс can0."
    config_model: ClassVar[type[BaseInterfaceConfig]] = CanConfig
    capabilities: ClassVar[DriverCapabilities] = DriverCapabilities(
        full_duplex=True,
        supports_loopback=True,
        supports_echo=True,
        supports_stream=True,
        supports_live_reconfigure=False,
        needs_exclusive_access=False,
        max_payload_bytes=64,  # кадр CAN FD; для 2.0A используйте packet_size <= 8+overhead
        bitrate_presets=(125_000, 250_000, 500_000, 1_000_000),
        required_capabilities=_CAPS,
        notes="Интерфейс должен быть поднят вне приложения (ip link).",
    )

    def __init__(self, config: CanConfig) -> None:
        super().__init__(config)
        self._bus: Any = None
        self._rx: asyncio.Queue[bytes] = asyncio.Queue()
        self._reader_task: asyncio.Task[None] | None = None
        self._effective_device: str | None = config.device

    @classmethod
    async def discover(cls) -> tuple[PortInfo, ...]:
        if can is None:
            return ()
        return await asyncio.to_thread(_discover_sync)

    async def _open(self) -> None:
        if can is None:
            raise TransportIOError("python-can не установлен: CAN недоступен")
        device = self._effective_device
        if not device:
            ports = _discover_sync()
            if not ports:
                raise FileNotFoundError("CAN-интерфейсы не найдены (can*, slcan*)")
            device = ports[0].device
        try:
            self._bus = await asyncio.to_thread(
                can.Bus,
                interface="socketcan",
                channel=device,
                fd=self._config.fd,
                receive_own_messages=False,
            )
        except Exception as exc:  # noqa: BLE001 - маппим в контракт
            raise TransportIOError(f"{device}: не удалось открыть SocketCAN: {exc}") from exc
        self._effective_device = device
        self._rx = asyncio.Queue()
        self._reader_task = asyncio.create_task(self._reader_loop(), name="can-rx")
        self._log.info("CAN открыт: %s fd=%s", device, self._config.fd)

    async def _reader_loop(self) -> None:
        assert self._bus is not None
        while True:
            msg = await asyncio.to_thread(self._bus.recv, 0.05)
            if msg is None:
                continue
            if self._config.receive_filters and msg.arbitration_id not in self._config.receive_filters:
                continue
            await self._rx.put(bytes(msg.data))

    async def _close(self) -> None:
        task, self._reader_task = self._reader_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        bus, self._bus = self._bus, None
        if bus is not None:
            await asyncio.to_thread(bus.shutdown)

    async def _send(self, payload: bytes) -> int:
        assert self._bus is not None
        max_dlc = 64 if self._config.fd else 8
        sent = 0
        while sent < len(payload):
            chunk = payload[sent : sent + max_dlc]
            msg = can.Message(
                arbitration_id=self._config.arbitration_id,
                data=chunk,
                is_extended_id=self._config.arbitration_id > 0x7FF,
                is_fd=self._config.fd,
            )
            await asyncio.to_thread(self._bus.send, msg)
            sent += len(chunk)
        return sent

    async def _receive(self, timeout: float) -> bytes:
        if timeout <= 0:
            try:
                return self._rx.get_nowait()
            except asyncio.QueueEmpty:
                return b""
        try:
            return await asyncio.wait_for(self._rx.get(), timeout)
        except TimeoutError:
            return b""

    def link_budget(self) -> LinkBudget | None:
        # ~130 бит на кадр CAN 2.0 (со stuffed-оверхедом), FD считается по байтам.
        return LinkBudget(
            line_bitrate_bps=float(self._config.bitrate),
            bits_per_byte=8.0,
            extra_bits_per_frame=0.0 if self._config.fd else 44.0,
            half_duplex=False,
        )

    def diagnostics(self) -> dict[str, Any]:
        base: dict[str, Any] = dict(super().diagnostics())
        base.update({"bitrate": self._config.bitrate, "fd": self._config.fd,
                     "python_can_available": can is not None})
        return base
