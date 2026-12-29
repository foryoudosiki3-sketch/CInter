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

import math
import time
from dataclasses import asdict, dataclass, field, replace
from enum import StrEnum
from multiprocessing import Queue
from typing import Any, ClassVar, Final, TypeAlias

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
    "Command",
    "Event",
    "CommandQueue",
    "TelemetryQueue",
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


Command: TypeAlias = CmdStart | CmdStop | CmdReset | CmdShutdown | CmdPing
Event: TypeAlias = EvtReady | EvtState | EvtSnapshot | EvtError | EvtFinished | EvtPong | EvtBye

# Аннотации очередей (строковые alias — без runtime-подписки mp.Queue).
CommandQueue: TypeAlias = "Queue[Command]"
TelemetryQueue: TypeAlias = "Queue[Event]"


def stamp[T: _Message](msg: T, msg_id: int) -> T:
    """Проставить монотонный id и время отправителя (вызывает отправитель)."""
    return replace(msg, msg_id=msg_id, ts_ns=time.perf_counter_ns())