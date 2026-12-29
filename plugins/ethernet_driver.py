"""
plugins/ethernet_driver.py — базовый плагин Ethernet/UDP (stdlib socket).

Два транспорта:
  * UDP — датаграмный loop между хостом тестера и стендом (peer host:port);
  * RAW (SOCK_DGRAM/ETH_P_ALL) — приём «сырых» кадров с интерфейса;
    требует CAP_NET_RAW, настройка интерфейса — CAP_NET_ADMIN.

Отсутствие привилегий/интерфейса обрабатывается корректной ошибкой
(PortUnavailableError/TransportIOError), приложение не падает.
"""

from __future__ import annotations

import asyncio
import glob
import os
import socket
from typing import Any, ClassVar, Final

from pydantic import Field, field_validator

from plugins.base import (
    BaseInterfaceConfig,
    BaseInterfaceDriver,
    DriverCapabilities,
    InterfaceKind,
    PortInfo,
    PortTransport,
    PortUnavailableError,
    TransportIOError,
)

__all__ = ["EthernetConfig", "EthernetDriver"]

_CAPS: Final[tuple[str, ...]] = ("CAP_NET_ADMIN", "CAP_NET_RAW")
_ETH_P_ALL: Final[int] = 0x0003


class EthernetConfig(BaseInterfaceConfig):
    """Параметры Ethernet/UDP-канала."""

    device: str | None = Field(
        default=None,
        description="Сетевой интерфейс (eth0, end0). Пусто — первый найденный non-lo.",
        json_schema_extra={"ui:widget": "device-select", "ui:order": 0},
    )
    transport: str = Field(
        default="udp",
        description="udp — датаграммы до peer; raw — SOCK_RAW ETH_P_ALL (нужен root/CAP_NET_RAW).",
        json_schema_extra={"ui:widget": "select", "ui:options": ["udp", "raw"], "ui:order": 10},
    )
    local_port: int = Field(
        default=47808,
        ge=1,
        le=65535,
        description="Локальный UDP порт (bind).",
        json_schema_extra={"ui:widget": "number", "ui:order": 11},
    )
    peer_host: str | None = Field(
        default=None,
        description="Адрес стенда-ответчика (host или host:port) для режима udp.",
        json_schema_extra={"ui:widget": "text", "ui:order": 12},
    )
    speed_bps: int = Field(
        default=100_000_000,
        ge=10_000_000,
        le=10_000_000_000,
        description="Номинальная ёмкость линка для utilization (автонегоциация не читается).",
        json_schema_extra={"ui:widget": "select", "ui:options": [10_000_000, 100_000_000, 1_000_000_000], "ui:order": 13},
    )

    @field_validator("transport", mode="before")
    @classmethod
    def _norm_transport(cls, v: Any) -> str:
        s = str(v).strip().lower()
        if s not in ("udp", "raw"):
            raise ValueError("transport должен быть 'udp' или 'raw'")
        return s


def _list_ifaces() -> list[str]:
    names: list[str] = []
    for path in sorted(glob.glob("/sys/class/net/*")):
        name = path.rsplit("/", 1)[-1]
        if name == "lo":
            continue
        names.append(name)
    return names


class _AsyncUdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, sink: asyncio.Queue[bytes]) -> None:
        self._sink = sink

    def datagram_received(self, data: bytes, addr: Any) -> None:  # noqa: ANN401
        if self._sink.full():
            return
        self._sink.put_nowait(data)

    def error_received(self, exc: Exception) -> None:
        pass


class EthernetDriver(BaseInterfaceDriver[EthernetConfig]):
    """UDP/Raw-socket транспорт поверх stdlib socket/asyncio."""

    plugin_id: ClassVar[str] = "ethernet"
    display_name: ClassVar[str] = "Ethernet (UDP / RAW)"
    kind: ClassVar[InterfaceKind] = InterfaceKind.ETHERNET
    description: ClassVar[str] = "UDP-датаграммы или SOCK_RAW ETH_P_ALL; для петлевой проверки линка."
    config_model: ClassVar[type[BaseInterfaceConfig]] = EthernetConfig
    capabilities: ClassVar[DriverCapabilities] = DriverCapabilities(
        full_duplex=True,
        supports_loopback=True,
        supports_echo=True,
        supports_stream=True,
        supports_live_reconfigure=False,
        needs_exclusive_access=False,
        max_payload_bytes=1472,  # MTU 1500 минус IP/UDP заголовки
        bitrate_presets=(10_000_000, 100_000_000, 1_000_000_000),
        required_capabilities=_CAPS,
        notes="Режим raw требует CAP_NET_RAW; поднятие интерфейса — CAP_NET_ADMIN.",
    )

    def __init__(self, config: EthernetConfig) -> None:
        super().__init__(config)
        self._rx: asyncio.Queue[bytes] = asyncio.Queue(maxsize=4096)
        self._sock: socket.socket | None = None
        self._transport: asyncio.BaseTransport | None = None
        self._raw_reader: asyncio.StreamReader | None = None
        self._raw_task: asyncio.Task[None] | None = None
        self._peer: tuple[str, int] | None = None
        self._effective_device: str | None = config.device

    @classmethod
    async def discover(cls) -> tuple[PortInfo, ...]:
        def scan() -> tuple[PortInfo, ...]:
            out: list[PortInfo] = []
            for name in _list_ifaces():
                up = False
                mac = ""
                try:
                    with open(f"/sys/class/net/{name}/operstate", encoding="utf-8") as fh:
                        up = fh.read().strip() == "up"
                    with open(f"/sys/class/net/{name}/address", encoding="utf-8") as fh:
                        mac = fh.read().strip()
                except OSError:
                    pass
                out.append(
                    PortInfo(
                        device=name,
                        label=f"{name} ({'up' if up else 'down'})",
                        kind=InterfaceKind.ETHERNET,
                        transport=PortTransport.NETWORK,
                        required_capabilities=_CAPS,
                        details=(("mac", mac),),
                    )
                )
            return tuple(out)

        return await asyncio.to_thread(scan)

    def _resolve_peer(self) -> tuple[str, int]:
        peer = self._config.peer_host
        if not peer:
            raise ConfigMissing("ethernet: не задан peer_host (адрес стенда)")
        host, _, port_s = peer.partition(":")
        return host, int(port_s) if port_s else self._config.local_port

    async def _open(self) -> None:
        cfg = self._config
        device = cfg.device
        if not device:
            ifaces = _list_ifaces()
            if not ifaces:
                raise PortUnavailableError("ethernet: сетевые интерфейсы не найдены")
            device = ifaces[0]
        self._effective_device = device

        if cfg.transport == "udp":
            self._peer = self._resolve_peer()
            loop = asyncio.get_running_loop()
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((cfg.device_bind_addr if hasattr(cfg, "device_bind_addr") else "0.0.0.0", cfg.local_port))
            except OSError as exc:
                sock.close()
                raise TransportIOError(f"ethernet: bind :{cfg.local_port} — {exc}") from exc
            sock.setblocking(False)
            self._sock = sock
            self._transport, _ = await loop.create_datagram_endpoint(
                lambda: _AsyncUdpProtocol(self._rx), sock=sock
            )
        else:
            try:
                sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(_ETH_P_ALL))
            except PermissionError as exc:
                raise PortUnavailableError(
                    f"ethernet: SOCK_RAW требует root/CAP_NET_RAW ({exc})"
                ) from exc
            except OSError as exc:
                raise TransportIOError(f"ethernet: AF_PACKET — {exc}") from exc
            try:
                sock.bind((device, _ETH_P_ALL))
            except OSError as exc:
                sock.close()
                raise TransportIOError(f"ethernet: bind {device} — {exc}") from exc
            sock.setblocking(False)
            self._sock = sock
            reader = asyncio.StreamReader(limit=1 << 20)
            protocol = asyncio.StreamReaderProtocol(reader)
            t, _ = await asyncio.get_running_loop().create_connection(
                lambda: protocol, sock=sock, server=False
            )
            self._transport = t
            self._raw_reader = reader
            self._raw_task = asyncio.create_task(self._raw_pump(), name="eth-raw-rx")
        self._log.info("ethernet открыт: %s (%s)", device, cfg.transport)

    async def _raw_pump(self) -> None:
        assert self._raw_reader is not None
        while True:
            try:
                data = await self._raw_reader.read(65536)
            except (OSError, ValueError):
                return
            if not data:
                return
            if not self._rx.full():
                self._rx.put_nowait(data)

    async def _close(self) -> None:
        task, self._raw_task = self._raw_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        t, self._transport = self._transport, None
        if t is not None:
            t.close()
        sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    async def _send(self, payload: bytes) -> int:
        cfg = self._config
        if cfg.transport == "udp":
            assert self._transport is not None and self._peer is not None
            # send() неблокирующий у datagram endpoint
            self._transport.sendto(payload)  # type: ignore[attr-defined]
            return len(payload)
        assert self._sock is not None
        frame = payload if payload.startswith(b"\x00") else payload
        destination = (self._effective_device or "", 0x0800, socket.PACKET_OUTGOING)  # noqa: F841
        await asyncio.to_thread(self._sock.send, frame)
        return len(frame)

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

    def link_budget(self) -> Any:
        # Ёмкость зависит от автонегоциации; по ТЗ метрика utilization для
        # ethernet рассчитывается только если оператор задал speed_bps.
        from domain.metrics import LinkBudget as _LB

        return _LB(line_bitrate_bps=float(self._config.speed_bps), bits_per_byte=8.0)

    def diagnostics(self) -> dict[str, Any]:
        base: dict[str, Any] = dict(super().diagnostics())
        base.update(
            {
                "transport": self._config.transport,
                "peer": f"{self._peer[0]}:{self._peer[1]}" if self._peer else None,
                "speed_bps": self._config.speed_bps,
            }
        )
        return base


class ConfigMissing(TransportIOError):
    """Не задан обязательный параметр (peer_host) — мапится движком в E_IO/E_CONFIG."""
