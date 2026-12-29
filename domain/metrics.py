"""
domain/metrics.py — [Information Expert] Потоковый расчёт метрик качества канала.

Инварианты:
  * O(1) памяти на пакет: Welford (avg/stddev), лог-гистограмма квантилей,
    скользящее окно sequence_id фиксированного размера, deque(maxlen=50).
    Ни одного списка, растущего с числом пакетов.
  * Время — только time.perf_counter_ns() (CLOCK_MONOTONIC). Timestamp'ы
    передаются движком из одной точки цикла, чтобы не добавлять джиттер IPC.
  * Чистый домен: не знает о плагинах, транспорте, FastAPI и очередях.
  * Не потокобезопасен намеренно: один экземпляр живёт в одном процессе engine.
"""

from __future__ import annotations

import math
import time
from collections import deque
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Any, Final, Self

__all__ = [
    "ErrorKind",
    "LinkBudget",
    "LossModel",
    "MetricsCollector",
    "MetricsSnapshot",
    "PacketErrorRecord",
    "PassCriteria",
    "RxOutcome",
    "Verdict",
]

_NS_PER_SEC: Final[float] = 1_000_000_000.0
_NS_PER_MS: Final[float] = 1_000_000.0
_US_PER_MS: Final[float] = 1_000.0
_DEFAULT_ERROR_LOG: Final[int] = 50
_HEX_PREVIEW: Final[int] = 24
_HIST_LINEAR: Final[int] = 16          # линейная зона 0..15 мкс (точность 1 мкс)
_HIST_SUB: Final[int] = 16             # 16 под-бакетов на октаву -> погрешность <= 6.25%
_HIST_OCTAVES: Final[int] = 40
_HIST_BUCKETS: Final[int] = _HIST_LINEAR + _HIST_SUB * _HIST_OCTAVES
_EPS: Final[float] = 1e-9


class LossModel(StrEnum):
    """Как считается «ожидаемое число пакетов».

    RESPONSE — Loopback/Echo: ждём ответ на каждый отправленный фрейм.
    SEQUENCE — Stream/Flood: односторонний поток, потери = дырки в sequence_id.
    """

    RESPONSE = "response"
    SEQUENCE = "sequence"


class ErrorKind(StrEnum):
    CRC = "crc"
    PAYLOAD_MISMATCH = "payload_mismatch"
    TIMEOUT = "timeout"
    MALFORMED = "malformed"
    DRIVER = "driver"


class RxOutcome(StrEnum):
    NEW = "new"
    DUPLICATE = "duplicate"
    LATE = "late"          # вне окна дедупликации: учтён как уникальный (приближение)


class Verdict(StrEnum):
    RUNNING = "RUNNING"
    PASS = "PASS"
    FAIL = "FAIL"


# --------------------------------------------------------------------------- #
# Value objects
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class LinkBudget:
    """Теоретическая ёмкость канала — поставщик: драйвер (plugins/base.py).

    bits_per_byte      — сколько бит занимает один байт «на проводе».
                         UART 8N1 = 1 старт + 8 данных + 1 стоп = 10.0.
    extra_bits_per_frame — накладные расходы кадра, не выражаемые в байтах
                         (CAN: interframe space, bit stuffing и т.п.).
    half_duplex        — среда общая для TX и RX (RS-485 2W): нагрузки суммируются.
    """

    line_bitrate_bps: float
    bits_per_byte: float = 8.0
    extra_bits_per_frame: float = 0.0
    half_duplex: bool = False

    def __post_init__(self) -> None:
        if not math.isfinite(self.line_bitrate_bps) or self.line_bitrate_bps <= 0:
            raise ValueError("line_bitrate_bps должен быть конечным положительным")
        if self.bits_per_byte < 1.0:
            raise ValueError("bits_per_byte должен быть >= 1")
        if self.extra_bits_per_frame < 0.0:
            raise ValueError("extra_bits_per_frame должен быть >= 0")

    @classmethod
    def for_uart(
        cls,
        baudrate: int,
        *,
        bytesize: int = 8,
        parity: str = "N",
        stopbits: float = 1.0,
        half_duplex: bool = False,
        extra_bits_per_frame: float = 0.0,
    ) -> Self:
        """Учёт старт/стоп-битов и бита чётности (ТЗ, п.4 «утилизация канала»)."""
        if baudrate <= 0:
            raise ValueError("baudrate должен быть > 0")
        if bytesize not in (5, 6, 7, 8):
            raise ValueError("bytesize должен быть 5..8")
        if stopbits not in (1.0, 1.5, 2.0):
            raise ValueError("stopbits должен быть 1, 1.5 или 2")
        p = parity.upper()
        if p not in ("N", "E", "O", "M", "S"):
            raise ValueError("parity должен быть N/E/O/M/S")
        parity_bits = 0.0 if p == "N" else 1.0  # Mark/Space тоже занимают бит
        bits = 1.0 + float(bytesize) + parity_bits + float(stopbits)
        return cls(float(baudrate), bits, extra_bits_per_frame, half_duplex)


@dataclass(frozen=True, slots=True)
class PassCriteria:
    """Критерии PASS/FAIL. Значения по умолчанию = ТЗ (0% потерь, 0 CRC)."""

    max_loss_pct: float = 0.0
    max_crc_errors: int = 0
    max_payload_mismatch: int = 0
    max_malformed_frames: int = 0
    max_timeouts: int | None = None
    max_rtt_ms: float | None = None
    max_jitter_ms: float | None = None
    min_goodput_bps: float | None = None


@dataclass(frozen=True, slots=True)
class PacketErrorRecord:
    index: int
    kind: ErrorKind
    elapsed_s: float
    wall_time_ns: int
    seq: int | None
    offset: int | None
    expected_hex: str
    actual_hex: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _hex_preview(data: bytes | None) -> str:
    if not data:
        return ""
    head = bytes(data[:_HEX_PREVIEW]).hex(" ")
    rest = len(data) - _HEX_PREVIEW
    return f"{head} …+{rest}B" if rest > 0 else head


# --------------------------------------------------------------------------- #
# O(1)-аккумуляторы
# --------------------------------------------------------------------------- #
@dataclass(slots=True)
class _Welford:
    """Welford online: mean и M2 без хранения выборки."""

    n: int = 0
    mean: float = 0.0
    m2: float = 0.0
    minimum: float = math.inf
    maximum: float = -math.inf

    def add(self, x: float) -> None:
        self.n += 1
        delta = x - self.mean
        self.mean += delta / self.n
        self.m2 += delta * (x - self.mean)
        if x < self.minimum:
            self.minimum = x
        if x > self.maximum:
            self.maximum = x

    @property
    def stddev(self) -> float:
        if self.n < 2:
            return 0.0
        return math.sqrt(max(0.0, self.m2) / (self.n - 1))


def _bucket_index(value_us: int) -> int:
    if value_us < _HIST_LINEAR:
        return max(0, value_us)
    bl = value_us.bit_length()
    octave = bl - 5
    if octave >= _HIST_OCTAVES:
        return _HIST_BUCKETS - 1
    mantissa = (value_us >> octave) - _HIST_LINEAR
    return _HIST_LINEAR + _HIST_SUB * octave + mantissa


def _bucket_upper_us(idx: int) -> int:
    if idx < _HIST_LINEAR:
        return idx + 1
    octave, mantissa = divmod(idx - _HIST_LINEAR, _HIST_SUB)
    return (_HIST_LINEAR + mantissa + 1) << octave


@dataclass(slots=True)
class _LatencyHistogram:
    """Фиксированная лог-гистограмма: аппроксимация перцентилей за O(1) памяти."""

    buckets: list[int] = field(default_factory=lambda: [0] * _HIST_BUCKETS)
    count: int = 0

    def add(self, value_us: int) -> None:
        self.buckets[_bucket_index(value_us)] += 1
        self.count += 1

    def percentile_ms(self, q: float) -> float | None:
        if self.count == 0:
            return None
        if not 0.0 < q <= 100.0:
            raise ValueError("q должен быть в (0, 100]")
        target = max(1, math.ceil(self.count * q / 100.0))
        acc = 0
        for idx, hits in enumerate(self.buckets):
            acc += hits
            if acc >= target:
                return _bucket_upper_us(idx) / _US_PER_MS
        return _bucket_upper_us(_HIST_BUCKETS - 1) / _US_PER_MS


class _SequenceWindow:
    """Дедупликация и учёт дырок в sequence_id за O(1) памяти.

    Кольцевая таблица «слот -> последний seq»: слот = seq & (window-1).
    Учитывает wrap-around модульной арифметики (seq_bits).
    """

    __slots__ = (
        "_half", "_mask", "_mod", "_slots", "_win_mask", "_window",
        "_first", "_highest", "_started",
        "duplicates", "late", "reordered", "unique",
    )

    def __init__(self, seq_bits: int, window: int) -> None:
        if not 8 <= seq_bits <= 64:
            raise ValueError("seq_bits должен быть 8..64")
        if window < 64 or window & (window - 1):
            raise ValueError("window должен быть степенью двойки >= 64")
        if window > (1 << (seq_bits - 1)):
            raise ValueError("window не может превышать половину пространства seq")
        self._mod = 1 << seq_bits
        self._mask = self._mod - 1
        self._half = self._mod >> 1
        self._window = window
        self._win_mask = window - 1
        self._slots: list[int] = [-1] * window
        self._first = 0
        self._highest = 0
        self._started = False
        self.unique = 0
        self.duplicates = 0
        self.late = 0
        self.reordered = 0

    @property
    def span(self) -> int:
        """Диапазон [first..highest] включительно с учётом переполнения seq."""
        if not self._started:
            return 0
        return ((self._highest - self._first) & self._mask) + 1

    def observe(self, seq: int) -> RxOutcome:
        s = seq & self._mask
        if not self._started:
            self._started = True
            self._first = s
            self._highest = s
            self._slots[s & self._win_mask] = s
            self.unique = 1
            return RxOutcome.NEW

        delta = (s - self._highest) & self._mask
        signed = delta - self._mod if delta >= self._half else delta
        if signed > 0:
            self._highest = s
        elif signed < -self._win_mask:
            # Слишком старый пакет: слот мог быть переиспользован, дедуп невозможен.
            self.late += 1
            self.unique += 1
            return RxOutcome.LATE
        else:
            self.reordered += 1

        slot = s & self._win_mask
        if self._slots[slot] == s:
            self.duplicates += 1
            return RxOutcome.DUPLICATE
        self._slots[slot] = s
        self.unique += 1
        return RxOutcome.NEW


# --------------------------------------------------------------------------- #
# Снэпшот (единственный объект, который уходит в IPC)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class MetricsSnapshot:
    run_id: str
    state: str
    snapshot_seq: int
    wall_time_ns: int
    mono_ns: int
    elapsed_s: float
    active_s: float
    progress: float | None
    planned_packets: int | None
    planned_duration_s: float | None
    verdict: Verdict
    verdict_reasons: tuple[str, ...]

    tx_packets: int
    tx_payload_bytes: int
    tx_wire_bytes: int
    rx_packets: int
    rx_payload_bytes: int
    rx_wire_bytes: int
    rx_frames: int
    expected_packets: int
    lost_packets: int
    loss_pct: float
    in_flight: int
    crc_errors: int
    payload_mismatch_errors: int
    malformed_frames: int
    timeouts: int
    duplicates: int
    out_of_order: int
    late_packets: int
    driver_errors: int
    resync_discarded_bytes: int
    errors_total: int

    rtt_count: int
    rtt_min_ms: float | None
    rtt_avg_ms: float | None
    rtt_max_ms: float | None
    rtt_jitter_ms: float
    rtt_jitter_rfc3550_ms: float
    rtt_p50_ms: float | None
    rtt_p95_ms: float | None
    rtt_p99_ms: float | None

    tx_goodput_bps: float
    rx_goodput_bps: float
    tx_wire_bps: float
    rx_wire_bps: float
    line_bitrate_bps: float | None
    utilization: float | None

    errors: tuple[PacketErrorRecord, ...]
    first_error: PacketErrorRecord | None

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe плоский словарь (WebSocket + exporter JSON/CSV)."""
        data = asdict(self)
        data["errors"] = [e.to_dict() for e in self.errors]
        data["first_error"] = self.first_error.to_dict() if self.first_error else None
        data["verdict_reasons"] = list(self.verdict_reasons)
        return data


# --------------------------------------------------------------------------- #
# Коллектор
# --------------------------------------------------------------------------- #
class MetricsCollector:
    """Накапливает метрики прогона. Все record_* — O(1) по времени и памяти."""

    def __init__(
        self,
        *,
        link: LinkBudget | None = None,
        loss_model: LossModel = LossModel.RESPONSE,
        frame_overhead_bytes: int = 0,
        seq_bits: int = 32,
        seq_window: int = 4096,
        error_log_size: int = _DEFAULT_ERROR_LOG,
        clock: Callable[[], int] = time.perf_counter_ns,
        wall_clock: Callable[[], int] = time.time_ns,
    ) -> None:
        if frame_overhead_bytes < 0:
            raise ValueError("frame_overhead_bytes должен быть >= 0")
        if error_log_size < 1:
            raise ValueError("error_log_size должен быть >= 1")
        self._link = link
        self._loss_model = loss_model
        self._overhead = frame_overhead_bytes
        self._seq_bits = seq_bits
        self._seq_window_size = seq_window
        self._error_log_size = error_log_size
        self._clock = clock
        self._wall_clock = wall_clock
        self.reset()

    # ------------------------- жизненный цикл ------------------------- #
    def reset(self) -> None:
        self._run_id: str = ""
        self._criteria: PassCriteria = PassCriteria()
        self._planned_packets: int | None = None
        self._planned_duration_s: float | None = None
        self._t_start_ns: int | None = None
        self._t_stop_ns: int | None = None
        self._t_first_ns: int | None = None
        self._t_last_ns: int | None = None
        self._snapshot_seq: int = 0

        self._tx_packets = 0
        self._tx_payload_bytes = 0
        self._tx_wire_bytes = 0
        self._rx_packets = 0
        self._rx_payload_bytes = 0
        self._rx_wire_bytes = 0
        self._rx_frames = 0
        self._answered = 0
        self._in_flight = 0
        self._crc_errors = 0
        self._mismatch_errors = 0
        self._malformed = 0
        self._timeouts = 0
        self._driver_errors = 0
        self._resync_bytes = 0
        self._errors_total = 0

        self._error_log: deque[PacketErrorRecord] = deque(maxlen=self._error_log_size)
        self._first_error: PacketErrorRecord | None = None
        self._rtt = _Welford()
        self._hist = _LatencyHistogram()
        self._jitter_rfc = 0.0
        self._prev_rtt_ms: float | None = None
        self._seq = _SequenceWindow(self._seq_bits, self._seq_window_size)

    def start(
        self,
        *,
        run_id: str,
        criteria: PassCriteria | None = None,
        planned_packets: int | None = None,
        planned_duration_s: float | None = None,
        now_ns: int | None = None,
    ) -> None:
        self.reset()
        self._run_id = run_id
        self._criteria = criteria or PassCriteria()
        self._planned_packets = planned_packets
        self._planned_duration_s = planned_duration_s
        self._t_start_ns = now_ns if now_ns is not None else self._clock()

    def stop(self, *, now_ns: int | None = None) -> None:
        if self._t_start_ns is not None and self._t_stop_ns is None:
            self._t_stop_ns = now_ns if now_ns is not None else self._clock()

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def is_running(self) -> bool:
        return self._t_start_ns is not None and self._t_stop_ns is None

    @property
    def in_flight(self) -> int:
        return self._in_flight

    # ------------------------- регистрация событий ------------------------- #
    def record_tx(
        self,
        seq: int,
        payload_bytes: int,
        *,
        wire_bytes: int | None = None,
        now_ns: int | None = None,
    ) -> None:
        now = self._touch(now_ns)
        self._tx_packets += 1
        self._tx_payload_bytes += payload_bytes
        self._tx_wire_bytes += wire_bytes if wire_bytes is not None else payload_bytes + self._overhead
        if self._loss_model is LossModel.RESPONSE:
            self._in_flight += 1
        del now, seq  # timestamp TX хранит движок в своём окне in-flight

    def record_rx(
        self,
        seq: int,
        payload_bytes: int,
        *,
        sent_at_ns: int | None = None,
        wire_bytes: int | None = None,
        now_ns: int | None = None,
    ) -> RxOutcome:
        """Валидный (CRC OK, payload OK) фрейм."""
        now = self._touch(now_ns)
        self._rx_frames += 1
        self._rx_wire_bytes += wire_bytes if wire_bytes is not None else payload_bytes + self._overhead
        outcome = self._seq.observe(seq)
        if outcome is RxOutcome.DUPLICATE:
            return outcome

        self._rx_packets += 1
        self._rx_payload_bytes += payload_bytes
        self._answered += 1
        self._release_in_flight()

        if sent_at_ns is not None:
            rtt_ns = now - sent_at_ns
            if rtt_ns >= 0:
                rtt_ms = rtt_ns / _NS_PER_MS
                self._rtt.add(rtt_ms)
                self._hist.add(rtt_ns // 1000)
                if self._prev_rtt_ms is not None:
                    d = abs(rtt_ms - self._prev_rtt_ms)
                    self._jitter_rfc += (d - self._jitter_rfc) / 16.0
                self._prev_rtt_ms = rtt_ms
        return outcome

    def record_payload_mismatch(
        self,
        seq: int,
        *,
        offset: int | None = None,
        expected: bytes | None = None,
        actual: bytes | None = None,
        wire_bytes: int | None = None,
        detail: str = "",
        now_ns: int | None = None,
    ) -> None:
        """Фрейм дошёл и CRC валиден, но содержимое не совпало с ожидаемым."""
        now = self._touch(now_ns)
        self._mismatch_errors += 1
        self._rx_frames += 1
        payload_len = len(actual) if actual is not None else 0
        self._rx_wire_bytes += wire_bytes if wire_bytes is not None else payload_len + self._overhead
        if self._seq.observe(seq) is not RxOutcome.DUPLICATE:
            self._answered += 1
            self._release_in_flight()
        self._log_error(ErrorKind.PAYLOAD_MISMATCH, seq, offset, expected, actual, detail, now)

    def record_crc_error(
        self,
        *,
        seq: int | None = None,
        offset: int | None = None,
        expected: bytes | None = None,
        actual: bytes | None = None,
        wire_bytes: int | None = None,
        detail: str = "",
        now_ns: int | None = None,
    ) -> None:
        """Битый фрейм. Если seq читается из заголовка — он «виден» (не потеря)."""
        now = self._touch(now_ns)
        self._crc_errors += 1
        self._rx_frames += 1
        if wire_bytes is not None:
            self._rx_wire_bytes += wire_bytes
        if seq is not None:
            if self._seq.observe(seq) is not RxOutcome.DUPLICATE:
                self._answered += 1
                self._release_in_flight()
        self._log_error(ErrorKind.CRC, seq, offset, expected, actual, detail, now)

    def record_timeout(
        self,
        seq: int | None = None,
        *,
        detail: str = "ответ не получен",
        now_ns: int | None = None,
    ) -> None:
        now = self._touch(now_ns)
        self._timeouts += 1
        self._release_in_flight()
        self._log_error(ErrorKind.TIMEOUT, seq, None, None, None, detail, now)

    def record_malformed(
        self,
        *,
        offset: int | None = None,
        actual: bytes | None = None,
        detail: str = "",
        now_ns: int | None = None,
    ) -> None:
        now = self._touch(now_ns)
        self._malformed += 1
        self._log_error(ErrorKind.MALFORMED, None, offset, None, actual, detail, now)

    def record_driver_error(self, detail: str, *, now_ns: int | None = None) -> None:
        now = self._touch(now_ns)
        self._driver_errors += 1
        self._log_error(ErrorKind.DRIVER, None, None, None, None, detail, now)

    def record_resync(self, discarded_bytes: int, *, now_ns: int | None = None) -> None:
        """Байты, выброшенные парсером при восстановлении синхронизации."""
        if discarded_bytes <= 0:
            return
        self._touch(now_ns)
        self._resync_bytes += discarded_bytes

    # ------------------------- снэпшот ------------------------- #
    def snapshot(self, *, state: str, now_ns: int | None = None) -> MetricsSnapshot:
        now = now_ns if now_ns is not None else self._clock()
        self._snapshot_seq += 1

        start = self._t_start_ns
        end = self._t_stop_ns if self._t_stop_ns is not None else now
        elapsed_s = (end - start) / _NS_PER_SEC if start is not None else 0.0
        if self._t_first_ns is not None and self._t_last_ns is not None:
            active_s = max(0.0, (min(self._t_last_ns, end) - self._t_first_ns) / _NS_PER_SEC)
        else:
            active_s = 0.0
        rate_window = active_s if active_s > _EPS else 0.0

        if self._loss_model is LossModel.RESPONSE:
            expected = max(0, self._tx_packets - self._in_flight)
            lost = max(0, expected - self._answered)
        else:
            expected = self._seq.span
            lost = max(0, expected - self._seq.unique)
        loss_pct = (100.0 * lost / expected) if expected else 0.0

        tx_goodput = (self._tx_payload_bytes * 8.0 / rate_window) if rate_window else 0.0
        rx_goodput = (self._rx_payload_bytes * 8.0 / rate_window) if rate_window else 0.0

        tx_wire_bps = rx_wire_bps = 0.0
        utilization: float | None = None
        line_rate: float | None = None
        if self._link is not None:
            line_rate = self._link.line_bitrate_bps
            if rate_window:
                tx_wire_bps = (
                    self._tx_wire_bytes * self._link.bits_per_byte
                    + self._tx_packets * self._link.extra_bits_per_frame
                ) / rate_window
                rx_wire_bps = (
                    self._rx_wire_bytes * self._link.bits_per_byte
                    + self._rx_frames * self._link.extra_bits_per_frame
                ) / rate_window
                offered = (tx_wire_bps + rx_wire_bps) if self._link.half_duplex else max(tx_wire_bps, rx_wire_bps)
                utilization = offered / line_rate

        progress: float | None = None
        if self._planned_packets:
            progress = min(1.0, self._tx_packets / self._planned_packets)
        elif self._planned_duration_s:
            progress = min(1.0, elapsed_s / self._planned_duration_s)
        if self._t_stop_ns is not None:
            progress = 1.0

        rtt_min = self._rtt.minimum if self._rtt.n else None
        rtt_avg = self._rtt.mean if self._rtt.n else None
        rtt_max = self._rtt.maximum if self._rtt.n else None
        jitter = self._rtt.stddev

        if self._t_stop_ns is None:
            verdict, reasons = Verdict.RUNNING, ()
        else:
            verdict, reasons = self._evaluate(loss_pct, rtt_max, jitter, rx_goodput, expected)

        return MetricsSnapshot(
            run_id=self._run_id,
            state=state,
            snapshot_seq=self._snapshot_seq,
            wall_time_ns=self._wall_clock(),
            mono_ns=now,
            elapsed_s=elapsed_s,
            active_s=active_s,
            progress=progress,
            planned_packets=self._planned_packets,
            planned_duration_s=self._planned_duration_s,
            verdict=verdict,
            verdict_reasons=reasons,
            tx_packets=self._tx_packets,
            tx_payload_bytes=self._tx_payload_bytes,
            tx_wire_bytes=self._tx_wire_bytes,
            rx_packets=self._rx_packets,
            rx_payload_bytes=self._rx_payload_bytes,
            rx_wire_bytes=self._rx_wire_bytes,
            rx_frames=self._rx_frames,
            expected_packets=expected,
            lost_packets=lost,
            loss_pct=loss_pct,
            in_flight=self._in_flight,
            crc_errors=self._crc_errors,
            payload_mismatch_errors=self._mismatch_errors,
            malformed_frames=self._malformed,
            timeouts=self._timeouts,
            duplicates=self._seq.duplicates,
            out_of_order=self._seq.reordered,
            late_packets=self._seq.late,
            driver_errors=self._driver_errors,
            resync_discarded_bytes=self._resync_bytes,
            errors_total=self._errors_total,
            rtt_count=self._rtt.n,
            rtt_min_ms=rtt_min,
            rtt_avg_ms=rtt_avg,
            rtt_max_ms=rtt_max,
            rtt_jitter_ms=jitter,
            rtt_jitter_rfc3550_ms=self._jitter_rfc,
            rtt_p50_ms=self._hist.percentile_ms(50.0),
            rtt_p95_ms=self._hist.percentile_ms(95.0),
            rtt_p99_ms=self._hist.percentile_ms(99.0),
            tx_goodput_bps=tx_goodput,
            rx_goodput_bps=rx_goodput,
            tx_wire_bps=tx_wire_bps,
            rx_wire_bps=rx_wire_bps,
            line_bitrate_bps=line_rate,
            utilization=utilization,
            errors=tuple(self._error_log),
            first_error=self._first_error,
        )

    # ------------------------- внутреннее ------------------------- #
    def _touch(self, now_ns: int | None) -> int:
        now = now_ns if now_ns is not None else self._clock()
        if self._t_first_ns is None:
            self._t_first_ns = now
        self._t_last_ns = now
        return now

    def _release_in_flight(self) -> None:
        if self._in_flight > 0:
            self._in_flight -= 1

    def _log_error(
        self,
        kind: ErrorKind,
        seq: int | None,
        offset: int | None,
        expected: bytes | None,
        actual: bytes | None,
        detail: str,
        now: int,
    ) -> None:
        self._errors_total += 1
        elapsed = (now - self._t_start_ns) / _NS_PER_SEC if self._t_start_ns is not None else 0.0
        record = PacketErrorRecord(
            index=self._errors_total,
            kind=kind,
            elapsed_s=elapsed,
            wall_time_ns=self._wall_clock(),
            seq=seq,
            offset=offset,
            expected_hex=_hex_preview(expected),
            actual_hex=_hex_preview(actual),
            detail=detail[:200],
        )
        # Кольцевой буфер хранит ПОСЛЕДНИЕ 50; первая ошибка сохраняется отдельно,
        # т.к. ТЗ требует видеть и «первые сбойные пакеты» (начало деградации).
        if self._first_error is None:
            self._first_error = record
        self._error_log.append(record)

    def _evaluate(
        self,
        loss_pct: float,
        rtt_max: float | None,
        jitter: float,
        goodput: float,
        expected: int,
    ) -> tuple[Verdict, tuple[str, ...]]:
        c = self._criteria
        reasons: list[str] = []
        if self._tx_packets == 0:
            reasons.append("трафик не отправлялся")
        if expected == 0 and self._tx_packets > 0:
            reasons.append("нет ни одного ожидаемого ответа")
        if loss_pct > c.max_loss_pct:
            reasons.append(f"потери {loss_pct:.4f}% > {c.max_loss_pct:.4f}%")
        if self._crc_errors > c.max_crc_errors:
            reasons.append(f"CRC-ошибок {self._crc_errors} > {c.max_crc_errors}")
        if self._mismatch_errors > c.max_payload_mismatch:
            reasons.append(f"несовпадений payload {self._mismatch_errors} > {c.max_payload_mismatch}")
        if self._malformed > c.max_malformed_frames:
            reasons.append(f"битых кадров {self._malformed} > {c.max_malformed_frames}")
        if c.max_timeouts is not None and self._timeouts > c.max_timeouts:
            reasons.append(f"таймаутов {self._timeouts} > {c.max_timeouts}")
        if c.max_rtt_ms is not None and rtt_max is not None and rtt_max > c.max_rtt_ms:
            reasons.append(f"max RTT {rtt_max:.3f} мс > {c.max_rtt_ms:.3f} мс")
        if c.max_jitter_ms is not None and jitter > c.max_jitter_ms:
            reasons.append(f"джиттер {jitter:.3f} мс > {c.max_jitter_ms:.3f} мс")
        if c.min_goodput_bps is not None and goodput < c.min_goodput_bps:
            reasons.append(f"goodput {goodput:.0f} бит/с < {c.min_goodput_bps:.0f} бит/с")
        if self._driver_errors:
            reasons.append(f"ошибок драйвера: {self._driver_errors}")
        return (Verdict.FAIL, tuple(reasons)) if reasons else (Verdict.PASS, ())