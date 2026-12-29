"""
plugins/uart_driver.py — драйвер UART/TTL и RS-485/RS-232 на pyserial.

Особенности (ТЗ, п.2.1):
  * автообнаружение /dev/ttyUSB*, /dev/ttyAMA*, /dev/ttyACM*, /dev/serial*
    через serial.tools.list_ports + glob (без падения, если портов нет);
  * пресеты baudrate до 115200 + произвольное значение;
  * data bits / parity / stop bits учитываются в LinkBudget.for_uart
    (утилизация канала по ТЗ, п.4);
  * RS-485: управление направлением DE/RE делегируется ЯДРУ Linux через
    serial.rs485.RS485Settings (ioctl TIOCSRS485). Никакого ручного
    дёрганья пинов GPIO из Python;
  * блокирующие вызовы pyserial оборачиваются в asyncio.to_thread —
    event loop движка не блокируется.

Драйвер — транспорт «сырых байт»; кадрирование/CRC делает domain/framer.
"""

from __future__ import annotations

import asyncio
import glob
import os
import re
from typing import Any, ClassVar, Final

from pydantic import Field, field_validator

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

try:  # импорт защищён: приложение стартует и без pyserial
    import serial
    from serial import rs485 as _rs485
    from serial.tools import list_ports as _list_ports
except Exception:  # pragma: no cover - деградация без библиотеки
    serial = None  # type: ignore[assignment]
    _rs485 = None  # type: ignore[assignment]
    _list_ports = None  # type: ignore[assignment]

__all__ = ["BAUD_PRESETS", "UartConfig", "UartRs485Driver", "UartTtlDriver"]

BAUD_PRESETS: Final[tuple[int, ...]] = (
    1200, 2400, 4800, 9600, 19200, 38400, 57600, 115200,
)
_PARITIES: Final[frozenset[str]] = frozenset("NEOMS")
_STOPBITS_ALLOWED: Final[frozenset[float]] = frozenset({1.0, 1.5, 2.0})
_TTY_GLOBS: Final[tuple[str, ...]] = (
    "/dev/ttyUSB*", "/dev/ttyAMA*", "/dev/ttyACM*", "/dev/serial/*",
)
_USB_VID_PID_RE: Final[re.Pattern[str]] = re.compile(r"([0-9A-Fa-f]{4}):([0-9A-Fa-f]{4})")


class UartConfig(BaseInterfaceConfig):
    """Параметры последовательного порта."""

    device: str | None = Field(
        default=None,
        description="Порт (/dev/ttyUSB0, /dev/ttyAMA1). Пусто — первый обнаруженный.",
        json_schema_extra={"ui:widget": "device-select", "ui:order": 0},
    )
    baudrate: int = Field(
        default=115200,
        ge=1200,
        le=5_000_000,
        description="Скорость, бод (пресеты до 115200 + произвольное значение).",
        json_schema_extra={
            "ui:widget": "baud-select",
            "ui:presets": list(BAUD_PRESETS),
            "ui:order": 10,
        },
    )
    bytesize: int = Field(
        default=8,
        ge=5,
        le=8,
        description="Data bits (5..8).",
        json_schema_extra={"ui:widget": "select", "ui:options": [5, 6, 7, 8], "ui:order": 11},
    )
    parity: str = Field(
        default="N",
        description="Чётность: N(нет) E(чёт) O(нечёт) M(mark) S(space).",
        json_schema_extra={
            "ui:widget": "select",
            "ui:options": ["N", "E", "O", "M", "S"],
            "ui:order": 12,
        },
    )
    stopbits: float = Field(
        default=1.0,
        description="Стоп-биты: 1, 1.5 или 2.",
        json_schema_extra={
            "ui:widget": "select",
            "ui:options": [1.0, 1.5, 2.0],
            "ui:order": 13,
        },
    )
    rtscts: bool = Field(
        default=False,
        description="Аппаратный flow control RTS/CTS.",
        json_schema_extra={"ui:widget": "checkbox", "ui:order": 14},
    )
    xonxoff: bool = Field(
        default=False,
        description="Программный flow control XON/XOFF.",
        json_schema_extra={"ui:widget": "checkbox", "ui:order": 15},
    )
    rs485_mode: bool = Field(
        default=False,
        description="Режим RS-485 (DE/RE управляются ядром через RS485Settings).",
        json_schema_extra={"ui:widget": "checkbox", "ui:order": 20},
    )
    rs485_rx_enable_duration_ms: float = Field(
        default=0.0,
        ge=0.0,
        le=1000.0,
        description="DELAY-RTS: сколько мс держать приём включённым после передачи (0 — по драйверу).",
        json_schema_extra={"ui:widget": "number", "ui:order": 21},
    )

    @field_validator("parity", mode="before")
    @classmethod
    def _norm_parity(cls, v: Any) -> str:
        s = str(v).strip().upper()[:1]
        if s not in _PARITIES:
            raise ValueError("parity должен быть N/E/O/M/S")
        return s

    @field_validator("stopbits", mode="before")
    @classmethod
    def _norm_stopbits(cls, v: Any) -> float:
        f = float(v)
        if f not in _STOPBITS_ALLOWED:
            raise ValueError("stopbits должен быть 1, 1.5 или 2")
        return f


def _classify_port(
    device: str, description: str, hwid: str
) -> tuple[PortTransport, int | None, int | None]:
    transport = PortTransport.UNKNOWN
    vid: int | None = None
    pid: int | None = None
    text = f"{description} {hwid}".lower()
    m = _USB_VID_PID_RE.search(hwid or "") or _USB_VID_PID_RE.search(text)
    if m:
        vid, pid = int(m.group(1), 16), int(m.group(2), 16)
    if "usb" in text or device.startswith(("/dev/ttyUSB", "/dev/ttyACM")):
        transport = PortTransport.USB
    elif device.startswith(("/dev/ttyAMA", "/dev/ttyS")):
        transport = PortTransport.BUILTIN
    return transport, vid, pid


def _discover_sync() -> tuple[PortInfo, ...]:
    """Синхронный скан (list_ports + glob). Не падает, если портов в ОС нет."""
    found: dict[str, PortInfo] = {}

    if _list_ports is not None:
        try:
            entries = list(_list_ports.comports())
        except Exception:  # noqa: BLE001 - отсутствие udev/доступа не валит приложение
            entries = []
        for e in entries:
            dev = str(e.device)
            if not dev.startswith("/dev/"):
                continue
            transport, vid, pid = _classify_port(dev, e.description or "", e.hwid or "")
            found[dev] = PortInfo(
                device=dev,
                label=(e.description or dev).splitlines()[0].strip(),
                kind=InterfaceKind.UART,
                transport=transport,
                vid=vid,
                pid=pid,
                serial_number=getattr(e, "serial_number", None),
                hwid=e.hwid or "",
                details=(("description", e.description or ""),),
            )

    # Резервный glob: срабатывает и когда pyserial не распознаёт порт.
    for pattern in _TTY_GLOBS:
        for path in sorted(glob.glob(pattern)):
            real = os.path.realpath(path)
            for dev in (path, real):
                if dev in found or not os.path.exists(dev):
                    continue
                transport, vid, pid = _classify_port(dev, "", "")
                found[dev] = PortInfo(
                    device=dev,
                    label=os.path.basename(real),
                    kind=InterfaceKind.UART,
                    transport=transport,
                    vid=vid,
                    pid=pid,
                    details=(("via", "glob"),),
                )

    return tuple(sorted(found.values(), key=lambda p: p.device))


class _UartDriverBase(BaseInterfaceDriver[UartConfig]):
    """Общая реализация UART-транспорта поверх blocking Serial."""

    config_model: ClassVar[type[BaseInterfaceConfig]] = UartConfig
    half_duplex_default: ClassVar[bool] = False

    def __init__(self, config: UartConfig) -> None:
        super().__init__(config)
        self._port: Any = None
        self._effective_device: str | None = config.device

    # ---------------------------- discovery ---------------------------- #
    @classmethod
    async def discover(cls) -> tuple[PortInfo, ...]:
        if serial is None:
            return ()
        return await asyncio.to_thread(_discover_sync)

    # ---------------------------- lifecycle ---------------------------- #
    def _open_sync(self) -> Any:
        if serial is None:  # pragma: no cover
            raise TransportIOError("pyserial не установлен: UART недоступен")
        device = self._effective_device
        if not device:
            ports = _discover_sync()
            if not ports:
                raise FileNotFoundError(
                    "UART-порты не обнаружены (/dev/ttyUSB*, ttyAMA*, ttyACM*, serial*)"
                )
            device = ports[0].device
        cfg = self._config
        port = serial.Serial(
            port=device,
            baudrate=cfg.baudrate,
            bytesize=cfg.bytesize,
            parity=cfg.parity,
            stopbits=cfg.stopbits,
            rtscts=cfg.rtscts,
            xonxoff=cfg.xonxoff,
            timeout=0,          # non-blocking read
            write_timeout=5.0,
            dsrdtr=False,
        )
        if cfg.rs485_mode and _rs485 is not None:
            # Направление DE/RE переключает ядро (TIOCSRS485); GPIO не трогаем.
            try:
                port.rs485_mode = _rs485.RS485Settings(
                    rts_level_for_tx=True,
                    rts_level_for_rx=False,
                    loopback=False,
                    delay_before_tx_ms=0.0,
                    delay_before_rx_ms=cfg.rs485_rx_enable_duration_ms,
                )
            except OSError as exc:  # адаптер/драйвер не поддерживает RS485 ioctl
                port.close()
                raise TransportIOError(f"{device}: RS485Settings не поддерживается: {exc}") from exc
        self._effective_device = device
        return port

    async def _open(self) -> None:
        if serial is None:
            raise TransportIOError("pyserial не установлен: UART недоступен")
        self._port = await asyncio.to_thread(self._open_sync)
        self._log.info(
            "порт открыт: %s @ %d %d%s%.1f rs485=%s",
            self._effective_device,
            self._config.baudrate,
            self._config.bytesize,
            self._config.parity,
            self._config.stopbits,
            self._config.rs485_mode,
        )

    async def _close(self) -> None:
        port, self._port = self._port, None
        if port is not None:
            await asyncio.to_thread(port.close)

    async def _send(self, payload: bytes) -> int:
        port = self._port
        if port is None:
            raise TransportIOError("порт закрыт")
        written = await asyncio.to_thread(port.write, payload)
        if written != len(payload):
            raise TransportIOError(f"записано {written} из {len(payload)} байт (write_timeout)")
        return int(written)

    async def _receive(self, timeout: float) -> bytes:
        port = self._port
        if port is None:
            raise TransportIOError("порт закрыт")
        chunk_limit = min(self._config.io_chunk_bytes, 65536)

        def read_once() -> bytes:
            waiting = port.in_waiting
            if waiting:
                return port.read(min(waiting, chunk_limit))
            return b""

        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(timeout, 0.0)
        poll = 0.002
        while True:
            data = await asyncio.to_thread(read_once)
            if data:
                return data
            remaining = deadline - loop.time()
            if remaining <= 0:
                return b""
            await asyncio.sleep(min(poll, remaining))

    async def flush(self) -> None:
        port = self._port
        if port is not None:
            await asyncio.to_thread(port.flush)

    async def purge(self) -> None:
        port = self._port
        if port is None:
            return

        def _purge() -> None:
            port.reset_input_buffer()
            port.reset_output_buffer()

        await asyncio.to_thread(_purge)

    # ---------------------------- budget/diag --------------------------- #
    def link_budget(self) -> LinkBudget | None:
        cfg = self._config
        return LinkBudget.for_uart(
            cfg.baudrate,
            bytesize=cfg.bytesize,
            parity=cfg.parity,
            stopbits=cfg.stopbits,
            half_duplex=self.half_duplex_default or cfg.rs485_mode,
        )

    def diagnostics(self) -> dict[str, Any]:
        base: dict[str, Any] = dict(super().diagnostics())
        base.update(
            {
                "baudrate": self._config.baudrate,
                "bytesize": self._config.bytesize,
                "parity": self._config.parity,
                "stopbits": self._config.stopbits,
                "rs485_mode": self._config.rs485_mode,
                "half_duplex": self._config.rs485_mode or self.half_duplex_default,
                "pyserial_available": serial is not None,
            }
        )
        return base


class UartTtlDriver(_UartDriverBase):
    """UART / TTL / RS-232 (USB-TTL адаптеры и встроенные ttyAMA)."""

    plugin_id: ClassVar[str] = "uart_ttl"
    display_name: ClassVar[str] = "UART / TTL / RS-232"
    kind: ClassVar[InterfaceKind] = InterfaceKind.UART
    description: ClassVar[str] = (
        "Последовательный порт на pyserial: скорость до 115200+, parity, стоп-биты."
    )
    half_duplex_default: ClassVar[bool] = False
    capabilities: ClassVar[DriverCapabilities] = DriverCapabilities(
        full_duplex=True,
        supports_loopback=True,
        supports_echo=True,
        supports_stream=True,
        supports_live_reconfigure=False,
        needs_exclusive_access=True,
        max_payload_bytes=65535,
        bitrate_presets=BAUD_PRESETS,
        required_capabilities=(),
        notes="Доступ к порту: пользователь в группах dialout/gpio.",
    )


class UartRs485Driver(UartTtlDriver):
    """RS-485: полудуплекс, направление DE/RE управляется ядром (RS485Settings)."""

    plugin_id: ClassVar[str] = "rs485"
    display_name: ClassVar[str] = "RS-485 (полудуплекс)"
    kind: ClassVar[InterfaceKind] = InterfaceKind.RS485
    description: ClassVar[str] = (
        "RS-485 через TIOCSRS485 (serial.rs485.RS485Settings): RTS/DE переключает ядро, "
        "GPIO из Python не используется."
    )
    half_duplex_default: ClassVar[bool] = True
    capabilities: ClassVar[DriverCapabilities] = DriverCapabilities(
        full_duplex=False,
        supports_loopback=True,
        supports_echo=True,
        supports_stream=True,
        supports_live_reconfigure=False,
        needs_exclusive_access=True,
        max_payload_bytes=65535,
        bitrate_presets=BAUD_PRESETS,
        required_capabilities=(),
        notes="2-проводная шина: LinkBudget.for_uart(..., half_duplex=True), TX+RX суммируются.",
    )

    async def _open(self) -> None:
        self._config = self._config.model_copy(update={"rs485_mode": True})
        await super()._open()
