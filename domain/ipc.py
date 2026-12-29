"""
domain/ipc.py — контракт межпроцессного взаимодействия (IPC v1).

Чистые DTO: только stdlib + domain.metrics (MetricsSnapshot).
Все сообщения frozen/slots/kw_only — безопасны для pickle protocol 5 и
не могут быть случайно мутированы после отправки в очередь.

Часовые домены:
  * ts_ns / все замеры — time.perf_counter_ns() (CLOCK_MONOTONIC, общий
    для процессов на Linux);
  * wall_time_ns в отчётах — time.time_ns().
Смешивать домены запрещено.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import asdict, dataclass, field, is_dataclass, replace
from enum import StrEnum
from multiprocessing import Queue
from typing import Any, ClassVar, Final, TypeAlias
from collections.abc import Mapping

from domain.metrics import MetricsSnapshot

__all__ = [
    "PROTO_VERSION",
    "CMD_QUEUE_MAXSIZE",
    "TLM_QUEUE_MAXSIZE",
    "ErrorCode",
    "EngineState",
    "TestMode",
    "PatternKind",
    "FinishReason",
    "TestSpecDTO",
    "CmdStart",
    "CmdStop",
    "CmdReset",
    "CmdShutdown",
    "CmdPing",
    "EvtReady",
    "EvtState",
    "EvtSnapshot",
    "EvtError",
    "EvtFinished",
    "EvtPong",
    "EvtBye",
    "Message",
    "Command",
    "Event",
    "CommandQueue",
    "TelemetryQueue",
    # строковые константы типов сообщений (для match/логирования без импорта классов)
    "CMD_START",
    "CMD_STOP",
    "CMD_RESET",
    "CMD_SHUTDOWN",
    "CMD_PING",
    "EVT_READY",
    "EVT_STATE",
    "EVT_SNAPSHOT",
    "EVT_ERROR",
    "EVT_FINISHED",
    "EVT_PONG",
    "EVT_BYE",
    "to_dict",
    "from_dict",
    "encode",
    "decode",
    "stamp",
]

PROTO_VERSION: Final[int] = 1
CMD_QUEUE_MAXSIZE: Final[int] = 64   # надёжная очередь команд
TLM_QUEUE_MAXSIZE: Final[int] = 4    # lossy latest-wins очередь телеметрии
PACKET_SIZE_MAX: Final[int] = 65535  # ширина поля LEN (uint16) в кадре


class ErrorCode(StrEnum):
    E_BUSY = "E_BUSY"
    E_UNKNOWN_PLUGIN = "E_UNKNOWN_PLUGIN"
    E_CONFIG = "E_CONFIG"
    E_DEVICE_NOT_FOUND = "E_DEVICE_NOT_FOUND"
    E_PERMISSION = "E_PERMISSION"
    E_IO = "E_IO"
    E_PROTO = "E_PROTO"
    E_INTERNAL = "E_INTERNAL"


class EngineState(StrEnum):
    IDLE = "idle"
    PREPARING = "preparing"
    RUNNING = "running"
    STOPPING = "stopping"
    FINISHED = "finished"
    FAILED = "failed"


class TestMode(StrEnum):
    LOOPBACK = "loopback"
    ECHO = "echo"
    STREAM = "stream"


class PatternKind(StrEnum):
    ZEROS = "zeros"
    AA55 = "aa55"
    PRBS = "prbs"


class FinishReason(StrEnum):
    COMPLETED = "completed"   # лимит count/duration исчерпан
    STOPPED = "stopped"       # cmd.stop
    ERROR = "error"           # сбой драйвера/внутренняя ошибка
    SHUTDOWN = "shutdown"     # cmd.shutdown / сигнал


# --------------------------------------------------------------------------- #
# Спецификация теста
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class TestSpecDTO:
    """Параметры прогона. count и duration могут быть оба None => до cmd.stop."""

    mode: TestMode
    packet_size: int
    count: int | None = None
    duration_s: float | None = None
    timeout_ms: float = 1000.0
    pattern: PatternKind = PatternKind.PRBS
    seed: int = 0
    rate_limit_bps: int | None = None
    peer: str | None = None

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        """Повторная валидация в ребёнке: pickle НЕ вызывает __post_init__."""
        if not isinstance(self.packet_size, int) or not 1 <= self.packet_size <= PACKET_SIZE_MAX:
            raise ValueError(f"packet_size должен быть 1..{PACKET_SIZE_MAX}")
        if self.count is not None and (not isinstance(self.count, int) or self.count < 1):
            raise ValueError("count должен быть >= 1 или None")
        if self.duration_s is not None and (
            not math.isfinite(self.duration_s) or self.duration_s <= 0
        ):
            raise ValueError("duration_s должен быть конечным > 0 или None")
        if not math.isfinite(self.timeout_ms) or self.timeout_ms <= 0:
            raise ValueError("timeout_ms должен быть конечным > 0")
        if self.rate_limit_bps is not None and (
            not isinstance(self.rate_limit_bps, int) or self.rate_limit_bps < 1
        ):
            raise ValueError("rate_limit_bps должен быть >= 1 или None")
        if not isinstance(self.seed, int):
            raise ValueError("seed должен быть int")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# --------------------------------------------------------------------------- #
# Базовое сообщение
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True, kw_only=True)
class _Message:
    kind: ClassVar[str] = ""
    msg_id: int = 0
    ts_ns: int = 0
    run_id: str | None = None


# ------------------------------- команды ---------------------------------- #
@dataclass(frozen=True, slots=True, kw_only=True)
class CmdStart(_Message):
    kind: ClassVar[str] = "cmd.start"
    plugin_id: str
    config: dict[str, Any]
    test: TestSpecDTO
    criteria: dict[str, Any] = field(default_factory=dict)
    telemetry_hz: float = 4.0

    def __post_init__(self) -> None:
        if not self.run_id:
            raise ValueError("cmd.start требует run_id")
        if not 0.5 <= self.telemetry_hz <= 10.0:
            raise ValueError("telemetry_hz должен быть 0.5..10.0")
        self.test.validate()


@dataclass(frozen=True, slots=True, kw_only=True)
class CmdStop(_Message):
    kind: ClassVar[str] = "cmd.stop"
    drain_timeout_s: float = 1.0

    def __post_init__(self) -> None:
        if not math.isfinite(self.drain_timeout_s) or self.drain_timeout_s < 0:
            raise ValueError("drain_timeout_s должен быть >= 0")


@dataclass(frozen=True, slots=True, kw_only=True)
class CmdReset(_Message):
    kind: ClassVar[str] = "cmd.reset"


@dataclass(frozen=True, slots=True, kw_only=True)
class CmdShutdown(_Message):
    kind: ClassVar[str] = "cmd.shutdown"
    reason: str = "shutdown"


@dataclass(frozen=True, slots=True, kw_only=True)
class CmdPing(_Message):
    kind: ClassVar[str] = "cmd.ping"
    nonce: int


# ------------------------------- события ---------------------------------- #
@dataclass(frozen=True, slots=True, kw_only=True)
class EvtReady(_Message):
    kind: ClassVar[str] = "evt.ready"
    pid: int
    python: str
    plugins: tuple[str, ...]
    proto_version: int = PROTO_VERSION


@dataclass(frozen=True, slots=True, kw_only=True)
class EvtState(_Message):
    kind: ClassVar[str] = "evt.state"
    state: EngineState
    detail: str = ""


@dataclass(frozen=True, slots=True, kw_only=True)
class EvtSnapshot(_Message):
    kind: ClassVar[str] = "evt.snapshot"
    seq: int
    state: EngineState
    metrics: MetricsSnapshot


@dataclass(frozen=True, slots=True, kw_only=True)
class EvtError(_Message):
    kind: ClassVar[str] = "evt.error"
    code: ErrorCode
    message: str
    fatal: bool = False
    traceback: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EvtFinished(_Message):
    kind: ClassVar[str] = "evt.finished"
    reason: FinishReason
    report: dict[str, Any]


@dataclass(frozen=True, slots=True, kw_only=True)
class EvtPong(_Message):
    kind: ClassVar[str] = "evt.pong"
    nonce: int
    pid: int


@dataclass(frozen=True, slots=True, kw_only=True)
class EvtBye(_Message):
    kind: ClassVar[str] = "evt.bye"
    pid: int
    reason: str = ""


# Публичный alias базового сообщения: любой cmd.*/evt.* — это Message.
Message: TypeAlias = "_Message"

CMD_START: Final[str] = CmdStart.kind
CMD_STOP: Final[str] = CmdStop.kind
CMD_RESET: Final[str] = CmdReset.kind
CMD_SHUTDOWN: Final[str] = CmdShutdown.kind
CMD_PING: Final[str] = CmdPing.kind
EVT_READY: Final[str] = EvtReady.kind
EVT_STATE: Final[str] = EvtState.kind
EVT_SNAPSHOT: Final[str] = EvtSnapshot.kind
EVT_ERROR: Final[str] = EvtError.kind
EVT_FINISHED: Final[str] = EvtFinished.kind
EVT_PONG: Final[str] = EvtPong.kind
EVT_BYE: Final[str] = EvtBye.kind


# --------------------------------------------------------------------------- #
# JSON-кодирование (для WebSocket / HTTP; IPC между процессами — pickle)
# --------------------------------------------------------------------------- #
_EVENT_REGISTRY: Final[dict[str, type[_Message]]] = {
    cls.kind: cls
    for cls in (
        CmdStart, CmdStop, CmdReset, CmdShutdown, CmdPing,
        EvtReady, EvtState, EvtSnapshot, EvtError, EvtFinished, EvtPong, EvtBye,
    )
}


def to_dict(msg: Any) -> dict[str, Any]:
    """Message | MetricsSnapshot | dict -> JSON-safe словарь с полем ``type``."""
    if isinstance(msg, dict):
        return msg
    if isinstance(msg, _Message):
        data = asdict(msg)
        data["type"] = type(msg).kind
        return data
    to_dict_fn = getattr(msg, "to_dict", None)
    if callable(to_dict_fn):
        return to_dict_fn()
    raise TypeError(f"неизвестный тип для сериализации: {type(msg)!r}")


def from_dict(data: Mapping[str, Any]) -> Any:
    """Обратное к to_dict восстановление события по полю ``type``."""
    kind = data.get("type") or data.get("kind")
    cls = _EVENT_REGISTRY.get(str(kind))
    if cls is None:
        raise ValueError(f"неизвестный тип сообщения: {kind!r}")
    payload = {k: v for k, v in data.items() if k not in ("type", "kind")}
    if cls is CmdStart and isinstance(payload.get("test"), Mapping):
        payload["test"] = TestSpecDTO(**payload["test"])
    if cls is EvtSnapshot and isinstance(payload.get("metrics"), Mapping):
        metrics = payload["metrics"]
        snap_cls = type(metrics)
        if snap_cls.__name__ != "MetricsSnapshot":  # уже готовый доменный объект
            from domain.metrics import MetricsSnapshot as _MS  # noqa: PLC0415

            metrics = _MS(**{k: v for k, v in metrics.items() if k != "errors"})
        payload["metrics"] = metrics
    return cls(**payload)


def _msg_to_dict(msg: Any) -> dict[str, Any]:
    """Message -> JSON-safe dict с полем ``type`` (строковый kind)."""
    return to_dict(msg)


def _evt_payload_dict(payload: Any) -> dict[str, Any]:
    """Полезная нагрузка события -> dict (EvtFinished уже несёт dict-отчёт)."""
    if isinstance(payload, dict):
        return payload
    return asdict(payload) if is_dataclass(payload) else {"value": str(payload)}


def encode(msg: Any) -> str:
    return json.dumps(to_dict(msg), ensure_ascii=False, default=str, separators=(",", ":"))


def decode(raw: str | bytes) -> Any:
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("ожидался JSON-объект")
    return from_dict(data)

Command: TypeAlias = CmdStart | CmdStop | CmdReset | CmdShutdown | CmdPing
Event: TypeAlias = EvtReady | EvtState | EvtSnapshot | EvtError | EvtFinished | EvtPong | EvtBye

# Аннотации очередей (строковые alias — без runtime-подписки mp.Queue).
CommandQueue: TypeAlias = "Queue[Command]"
TelemetryQueue: TypeAlias = "Queue[Event]"


def stamp[T: _Message](msg: T, msg_id: int) -> T:
    """Проставить монотонный id и время отправителя (вызывает отправитель)."""
    return replace(msg, msg_id=msg_id, ts_ns=time.perf_counter_ns())