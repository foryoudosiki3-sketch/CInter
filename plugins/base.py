"""
plugins/base.py — [Polymorphism] Абстрактный контракт драйвера интерфейса.

Ответственность модуля:
  * контракт жизненного цикла (Template Method: open/configure/send/receive/close);
  * привязка плагина к Pydantic-модели конфигурации и генерация JSON Schema;
  * самоописание плагина (PluginDescriptor) и автообнаружение портов;
  * поставка LinkBudget (ёмкость канала) в домен метрик.

Чего модуль НЕ делает: кадрирование, CRC, счёт метрик, IPC. Драйвер — это
транспорт «сырых байт»; сборка фреймов — ответственность domain/framer.py.

Направление зависимостей: plugins -> domain (домен ни от кого не зависит).
"""

from __future__ import annotations

import abc
import logging
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from types import TracebackType
from typing import Any, ClassVar, Final, Self, cast, final

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from domain.metrics import LinkBudget

__all__ = [
    "BaseInterfaceConfig",
    "BaseInterfaceDriver",
    "ConfigValidationError",
    "DriverCapabilities",
    "DriverError",
    "DriverState",
    "DriverStateError",
    "InterfaceKind",
    "PluginDescriptor",
    "PortInfo",
    "PortTransport",
    "PortUnavailableError",
    "TransportIOError",
]

DRIVER_API_VERSION: Final[int] = 1
"""Версия контракта плагина. Инкрементируется при несовместимых правках base.py."""


# --------------------------------------------------------------------------- #
# Типы предметной области транспорта
# --------------------------------------------------------------------------- #
class InterfaceKind(StrEnum):
    UART = "uart"
    RS485 = "rs485"
    RS232 = "rs232"
    CAN = "can"
    ETHERNET = "ethernet"
    SPI = "spi"
    I2C = "i2c"
    MODBUS_RTU = "modbus_rtu"
    MOCK = "mock"
    OTHER = "other"


class PortTransport(StrEnum):
    BUILTIN = "builtin"
    USB = "usb"
    PCI = "pci"
    VIRTUAL = "virtual"
    NETWORK = "network"
    UNKNOWN = "unknown"


class DriverState(StrEnum):
    CREATED = "created"
    OPEN = "open"
    CLOSED = "closed"
    FAULT = "fault"


# --------------------------------------------------------------------------- #
# Исключения (единая иерархия — движок мапит их в коды evt.error)
# --------------------------------------------------------------------------- #
class DriverError(Exception):
    """Базовая ошибка драйвера."""


class ConfigValidationError(DriverError):
    """Конфигурация не прошла валидацию схемы плагина (E_CONFIG)."""


class PortUnavailableError(DriverError):
    """Порт не найден, занят или недоступен по правам (E_DEVICE_NOT_FOUND / E_PERMISSION)."""


class DriverStateError(DriverError):
    """Операция недопустима в текущем состоянии жизненного цикла (E_BUSY)."""


class TransportIOError(DriverError):
    """Ошибка ввода-вывода на уровне ОС/адаптера (E_IO)."""


# --------------------------------------------------------------------------- #
# Value objects
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class PortInfo:
    """Найденный в системе порт/интерфейс. Picklable + JSON-serializable."""

    device: str
    label: str
    kind: InterfaceKind
    transport: PortTransport = PortTransport.UNKNOWN
    vid: int | None = None
    pid: int | None = None
    serial_number: str | None = None
    hwid: str = ""
    required_capabilities: tuple[str, ...] = ()
    details: tuple[tuple[str, str], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["details"] = dict(self.details)
        data["required_capabilities"] = list(self.required_capabilities)
        return data


@dataclass(frozen=True, slots=True)
class DriverCapabilities:
    """Статические возможности плагина для UI и оркестратора."""

    full_duplex: bool = True
    supports_loopback: bool = True
    supports_echo: bool = True
    supports_stream: bool = True
    supports_live_reconfigure: bool = False
    needs_exclusive_access: bool = True
    max_payload_bytes: int = 4096
    bitrate_presets: tuple[int, ...] = ()
    required_capabilities: tuple[str, ...] = ()
    notes: str = ""

    @property
    def half_duplex(self) -> bool:
        return not self.full_duplex


@dataclass(frozen=True, slots=True)
class PluginDescriptor:
    """Самоописание плагина: то, что plugin_manager отдаёт фронтенду."""

    plugin_id: str
    display_name: str
    kind: InterfaceKind
    description: str
    api_version: int
    module: str
    class_name: str
    capabilities: DriverCapabilities
    config_schema: dict[str, Any]
    supports_discovery: bool

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["capabilities"] = asdict(self.capabilities)
        data["capabilities"]["half_duplex"] = self.capabilities.half_duplex
        return data


# --------------------------------------------------------------------------- #
# Базовая Pydantic-модель конфигурации
# --------------------------------------------------------------------------- #
class BaseInterfaceConfig(BaseModel):
    """Общие поля всех плагинов. Наследники расширяют её своими полями.

    frozen=True  — конфиг иммутабельен, реконфигурация создаёт новый экземпляр;
    extra=forbid — опечатка в поле из UI не проглатывается молча.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        validate_default=True,
        str_strip_whitespace=True,
    )

    device: str | None = Field(
        default=None,
        description="Путь к устройству (/dev/ttyUSB0, can0, eth0). Пусто — автовыбор.",
        json_schema_extra={"ui:widget": "device-select", "ui:order": 0},
    )
    io_chunk_bytes: int = Field(
        default=4096,
        ge=64,
        le=1 << 20,
        description="Максимальный размер читаемого чанка, байт.",
        json_schema_extra={"ui:widget": "number", "ui:order": 900},
    )


# --------------------------------------------------------------------------- #
# Контракт драйвера
# --------------------------------------------------------------------------- #
class BaseInterfaceDriver[ConfigT: BaseInterfaceConfig](abc.ABC):
    """Абстрактный драйвер проводного интерфейса.

    Публичные методы жизненного цикла финальны (Template Method) и гарантируют:
      * валидацию конфигурации через `config_model`;
      * корректные переходы состояния и идемпотентность open/close;
      * единообразную нормализацию ошибок транспорта.

    Плагин реализует только `_open/_close/_send/_receive` (+ опциональные хуки).
    Все I/O-хуки — корутины и не должны блокировать event loop: блокирующие
    вызовы (pyserial sync, list_ports, ioctl) оборачиваются в asyncio.to_thread.
    """

    # --- обязательные атрибуты класса (заполняются плагином) ---------------- #
    plugin_id: ClassVar[str] = ""
    display_name: ClassVar[str] = ""
    kind: ClassVar[InterfaceKind] = InterfaceKind.OTHER
    description: ClassVar[str] = ""
    config_model: ClassVar[type[BaseModel]] = BaseInterfaceConfig
    capabilities: ClassVar[DriverCapabilities] = DriverCapabilities()
    api_version: ClassVar[int] = DRIVER_API_VERSION

    # ------------------------------------------------------------------ #
    # Инициализация
    # ------------------------------------------------------------------ #
    def __init__(self, config: ConfigT) -> None:
        if not isinstance(config, self.config_model):
            raise ConfigValidationError(
                f"{type(self).__name__}: ожидался конфиг {self.config_model.__name__}, "
                f"получен {type(config).__name__}"
            )
        self._config: ConfigT = config
        self._state: DriverState = DriverState.CREATED
        self._last_error: str | None = None
        self._log: logging.Logger = logging.getLogger(f"wired.plugins.{self.plugin_id or type(self).__name__}")

    def __repr__(self) -> str:  # pragma: no cover - отладочное
        return f"<{type(self).__name__} id={self.plugin_id!r} state={self._state} device={self._config.device!r}>"

    # ------------------------------------------------------------------ #
    # Интроспекция (используется plugin_manager до инстанцирования)
    # ------------------------------------------------------------------ #
    @classmethod
    def json_schema(cls) -> dict[str, Any]:
        """JSON Schema конфигурации для динамической формы UI."""
        return cls.config_model.model_json_schema()

    @classmethod
    def validate_config(cls, raw: Mapping[str, Any]) -> ConfigT:
        """Валидация сырого dict (из IPC/HTTP) в типизированный конфиг плагина."""
        try:
            model = cast(type[ConfigT], cls.config_model)
            return model.model_validate(dict(raw))
        except ValidationError as exc:
            raise ConfigValidationError(f"{cls.plugin_id or cls.__name__}: {exc}") from exc

    @classmethod
    def descriptor(cls) -> PluginDescriptor:
        return PluginDescriptor(
            plugin_id=cls.plugin_id,
            display_name=cls.display_name or cls.plugin_id,
            kind=cls.kind,
            description=cls.description or (cls.__doc__ or "").strip().split("\n")[0],
            api_version=cls.api_version,
            module=cls.__module__,
            class_name=cls.__name__,
            capabilities=cls.capabilities,
            config_schema=cls.json_schema(),
            supports_discovery=cls.discover.__func__ is not BaseInterfaceDriver.discover.__func__,
        )

    @classmethod
    async def discover(cls) -> tuple[PortInfo, ...]:
        """Автообнаружение устройств в ОС. По умолчанию плагин не умеет искать порты.

        Реализации обязаны быть неблокирующими (asyncio.to_thread для sysfs/udev).
        """
        return ()

    # ------------------------------------------------------------------ #
    # Свойства
    # ------------------------------------------------------------------ #
    @property
    @final
    def state(self) -> DriverState:
        return self._state

    @property
    @final
    def is_open(self) -> bool:
        return self._state is DriverState.OPEN

    @property
    @final
    def config(self) -> ConfigT:
        """Текущий конфиг (иммутабельная модель — безопасно разделять)."""
        return self._config

    @property
    @final
    def last_error(self) -> str | None:
        return self._last_error

    def link_budget(self) -> LinkBudget | None:
        """Теоретическая ёмкость канала для расчёта утилизации.

        None => метрика utilization не рассчитывается (например, Ethernet,
        где реальная ёмкость зависит от автонегоциации и не задана конфигом).
        """
        return None

    def diagnostics(self) -> Mapping[str, Any]:
        """Диагностика для отчёта/страницы состояния. Переопределяется плагином."""
        return {
            "plugin_id": self.plugin_id,
            "state": str(self._state),
            "device": self._config.device,
            "last_error": self._last_error,
        }

    # ------------------------------------------------------------------ #
    # Жизненный цикл — финальные шаблонные методы
    # ------------------------------------------------------------------ #
    @final
    async def open(self) -> None:
        """Инициализация транспорта (в ТЗ — init()). Идемпотентна."""
        if self._state is DriverState.OPEN:
            return
        try:
            await self._open()
        except Exception as exc:
            self._state = DriverState.FAULT
            self._last_error = repr(exc)
            raise self._normalize(exc, "open") from exc
        self._state = DriverState.OPEN
        self._last_error = None
        self._log.info("открыт: %s", self._config.device)

    @final
    async def configure(self, params: Mapping[str, Any]) -> None:
        """Частичная реконфигурация с полной ревалидациейmerged-модели."""
        merged: dict[str, Any] = {**self._config.model_dump(mode="python"), **dict(params)}
        new_config = self.validate_config(merged)
        if self._state is DriverState.OPEN and not self.capabilities.supports_live_reconfigure:
            raise DriverStateError(
                f"{self.plugin_id}: реконфигурация на открытом порту не поддерживается"
            )
        previous = self._config
        self._config = new_config
        try:
            await self._apply_config(new_config)
        except Exception as exc:
            self._config = previous
            self._state = DriverState.FAULT
            self._last_error = repr(exc)
            raise self._normalize(exc, "configure") from exc

    @final
    async def send(self, payload: bytes) -> int:
        """Отправка сырого буфера. Возвращает число реально записанных байт."""
        self._require_open("send")
        if not payload:
            return 0
        try:
            written = await self._send(payload)
        except Exception as exc:
            self._mark_fault(exc)
            raise self._normalize(exc, "send") from exc
        if not isinstance(written, int) or written < 0 or written > len(payload):
            err = TransportIOError(f"{self.plugin_id}: некорректный результат send(): {written!r}")
            self._mark_fault(err)
            raise err
        return written

    @final
    async def receive(self, timeout: float) -> bytes:
        """Чтение очередного чанка байт. b"" — таймаут (не ошибка).

        Возвращается именно ЧАНК, а не фрейм: сборка/ресинхронизация — framer.py.
        Реализация не имеет права делать блокирующий побайтовый read(1).
        """
        self._require_open("receive")
        if timeout < 0:
            raise ValueError("timeout must be >= 0")
        try:
            chunk = await self._receive(timeout)
        except Exception as exc:
            self._mark_fault(exc)
            raise self._normalize(exc, "receive") from exc
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            err = TransportIOError(f"{self.plugin_id}: receive() вернул {type(chunk).__name__}, ожидался bytes")
            self._mark_fault(err)
            raise err
        return bytes(chunk)

    @final
    async def close(self) -> None:
        """Закрытие транспорта. Идемпотентна, не бросает исключений транспорта."""
        if self._state is DriverState.CLOSED:
            return
        try:
            await self._close()
        except Exception as exc:  # noqa: BLE001 - close() не должен ронять оркестратор
            self._last_error = repr(exc)
            self._log.warning("ошибка при закрытии: %r", exc)
        finally:
            self._state = DriverState.CLOSED
            self._log.info("закрыт: %s", self._config.device)

    @final
    async def __aenter__(self) -> Self:
        await self.open()
        return self

    @final
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def flush(self) -> None:
        """Дождаться выгрузки TX-буфера в железо (важно для RS-485 DE-release)."""
        return None

    async def purge(self) -> None:
        """Сбросить накопленные RX/TX буферы драйвера/ОС."""
        return None

    # ------------------------------------------------------------------ #
    # Точки расширения для плагинов
    # ------------------------------------------------------------------ #
    @abc.abstractmethod
    async def _open(self) -> None:
        """Захватить ресурс и применить self.config. Бросает PortUnavailableError/TransportIOError."""

    @abc.abstractmethod
    async def _close(self) -> None:
        """Освободить ресурс. Должна быть безопасна при повторном вызове."""

    @abc.abstractmethod
    async def _send(self, payload: bytes) -> int:
        """Записать буфер, вернуть число записанных байт."""

    @abc.abstractmethod
    async def _receive(self, timeout: float) -> bytes:
        """Прочитать доступный чанк (не более io_chunk_bytes), b"" по таймауту."""

    async def _apply_config(self, config: ConfigT) -> None:
        """Применить новый конфиг. По умолчанию на открытом порту — перезапуск транспорта."""
        if self._state is DriverState.OPEN:
            await self._close()
            try:
                await self._open()
            except Exception:
                self._state = DriverState.FAULT
                raise

    # ------------------------------------------------------------------ #
    # Внутреннее
    # ------------------------------------------------------------------ #
    @final
    def _require_open(self, op: str) -> None:
        if self._state is not DriverState.OPEN:
            raise DriverStateError(f"{self.plugin_id}: {op}() недоступен в состоянии {self._state}")

    @final
    def _mark_fault(self, exc: BaseException) -> None:
        self._last_error = repr(exc)
        if isinstance(exc, (OSError, TransportIOError, PortUnavailableError)):
            self._state = DriverState.FAULT

    @final
    def _normalize(self, exc: BaseException, op: str) -> DriverError:
        if isinstance(exc, DriverError):
            return exc
        if isinstance(exc, PermissionError):
            return PortUnavailableError(f"{self.plugin_id}: нет прав на {self._config.device} ({exc})")
        if isinstance(exc, FileNotFoundError):
            return PortUnavailableError(f"{self.plugin_id}: устройство {self._config.device} не найдено")
        if isinstance(exc, OSError):
            return TransportIOError(f"{self.plugin_id}: {op}() OSError: {exc}")
        return TransportIOError(f"{self.plugin_id}: {op}() {exc!r}")