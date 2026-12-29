"""
domain/engine.py — оркестрация тестов в изолированном дочернем процессе.

Точка входа: run_engine_process(cmd_q, tlm_q) под multiprocessing spawn.
FSM: IDLE -> PREPARING -> RUNNING -> STOPPING -> FINISHED -> IDLE (+ FAILED).

Гарантии:
  * драйвер закрывается в finally при ЛЮБЫХ исключениях;
  * evt.finished отправляется ровно один раз на прогон (reliable put);
  * периодические evt.snapshot — latest-wins (drop-oldest при Full);
  * pacing по perf_counter_ns не даёт переполнить TX-буфер UART на 115200;
  * SIGTERM/SIGINT => graceful shutdown с drain и evt.bye.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import platform
import signal
import sys
import threading
import time
import traceback
from dataclasses import asdict, dataclass, field
from queue import Empty, Full
from typing import Any, Final

from domain.framer import FRAME_OVERHEAD, Frame, ParseResult, StreamParser, build_frame
from domain.generator import PatternGenerator
from domain.ipc import (
    PROTO_VERSION,
    Command,
    CommandQueue,
    CmdPing,
    CmdReset,
    CmdShutdown,
    CmdStart,
    CmdStop,
    EngineState,
    ErrorCode,
    Event,
    EvtBye,
    EvtError,
    EvtFinished,
    EvtPong,
    EvtReady,
    EvtSnapshot,
    EvtState,
    FinishReason,
    TelemetryQueue,
    TestMode,
    TestSpecDTO,
    stamp,
)
from domain.metrics import LossModel, MetricsCollector, PassCriteria
from infrastructure.plugin_manager import PluginManager, UnknownPluginError
from plugins.base import (
    BaseInterfaceDriver,
    ConfigValidationError,
    DriverError,
    DriverStateError,
    PortUnavailableError,
    TransportIOError,
)

__all__ = ["run_engine_process"]

_LOG: Final[logging.Logger] = logging.getLogger("wired.engine")
_RECV_TIMEOUT: Final[float] = 0.05
_MAX_IN_FLIGHT: Final[int] = 256
_SWEEP_INTERVAL: Final[float] = 0.02
_SEQ_BITS: Final[int] = 32
_SEQ_WINDOW: Final[int] = 4096
_NS: Final[float] = 1_000_000_000.0


# --------------------------------------------------------------------------- #
# Pacing: token bucket по perf_counter_ns
# --------------------------------------------------------------------------- #
class _TokenBucket:
    """Ограничение скорости в битах/с. burst = несколько кадров, не больше."""

    __slots__ = ("_rate", "_capacity", "_tokens", "_last_ns")

    def __init__(self, rate_bps: float, burst_bits: float) -> None:
        if rate_bps <= 0:
            raise ValueError("rate_bps должен быть > 0")
        self._rate = rate_bps
        self._capacity = max(burst_bits, rate_bps * 0.005)
        self._tokens = self._capacity
        self._last_ns = time.perf_counter_ns()

    async def consume(self, bits: float) -> None:
        while True:
            now = time.perf_counter_ns()
            self._tokens = min(
                self._capacity, self._tokens + (now - self._last_ns) / _NS * self._rate
            )
            self._last_ns = now
            if self._tokens >= bits:
                self._tokens -= bits
                return
            await asyncio.sleep((bits - self._tokens) / self._rate)


# --------------------------------------------------------------------------- #
# Контекст прогона
# --------------------------------------------------------------------------- #
@dataclass(slots=True)
class _RunContext:
    run_id: str
    plugin_id: str
    config: dict[str, Any]
    spec: TestSpecDTO
    criteria: PassCriteria
    driver: BaseInterfaceDriver[Any]
    generator: PatternGenerator
    parser: StreamParser
    metrics: MetricsCollector
    pacer: _TokenBucket | None
    wire_bits_per_frame: float
    started_wall_ns: int
    pending: dict[int, int] = field(default_factory=dict)   # seq -> sent_at_ns
    rx_queue: asyncio.Queue[Frame] = field(default_factory=lambda: asyncio.Queue(maxsize=64))
    tx_done: asyncio.Event = field(default_factory=asyncio.Event)
    drain_timeout_s: float = 1.0
    drain_deadline_ns: int = 0
    error: BaseException | None = None


def _code_for(exc: BaseException) -> ErrorCode:
    match exc:
        case UnknownPluginError():
            return ErrorCode.E_UNKNOWN_PLUGIN
        case ConfigValidationError() | ValueError() | TypeError():
            return ErrorCode.E_CONFIG
        case PortUnavailableError():
            return ErrorCode.E_DEVICE_NOT_FOUND
        case DriverStateError():
            return ErrorCode.E_BUSY
        case TransportIOError():
            return ErrorCode.E_IO
        case PermissionError():
            return ErrorCode.E_PERMISSION
        case FileNotFoundError():
            return ErrorCode.E_DEVICE_NOT_FOUND
        case OSError():
            return ErrorCode.E_IO
        case _:
            return ErrorCode.E_INTERNAL


# --------------------------------------------------------------------------- #
# Движок
# --------------------------------------------------------------------------- #
class _Engine:
    def __init__(self, cmd_q: CommandQueue, tlm_q: TelemetryQueue) -> None:
        self._cmd_q = cmd_q
        self._tlm_q = tlm_q
        self._manager = PluginManager()
        self._manager.load()

        self._state: EngineState = EngineState.IDLE
        self._inbox: asyncio.Queue[Command] = asyncio.Queue()
        self._stop = asyncio.Event()
        self._shutdown = asyncio.Event()
        self._pump_stop = threading.Event()

        self._run: _RunContext | None = None
        self._runner: asyncio.Task[None] | None = None
        self._telemetry_task: asyncio.Task[None] | None = None
        self._metrics = MetricsCollector()          # idle-коллектор для cmd.reset
        self._telemetry_hz: float = 4.0
        self._last_finished_run_id: str | None = None
        self._msg_id: int = 0

    # ------------------------- отправка событий ------------------------- #
    def _next(self, evt: Event) -> Event:
        self._msg_id += 1
        return stamp(evt, self._msg_id)

    def _send_lossy(self, evt: Event) -> None:
        """latest-wins: при Full выбрасываем самый старый снэпшот."""
        msg = self._next(evt)
        try:
            self._tlm_q.put_nowait(msg)
        except Full:
            with contextlib.suppress(Empty):
                self._tlm_q.get_nowait()
            with contextlib.suppress(Full):
                self._tlm_q.put_nowait(msg)
        except (OSError, ValueError) as exc:
            _LOG.error("tlm_q недоступна: %r", exc)

    def _send_reliable(self, evt: Event) -> None:
        """Терминальные события не имеют права быть вытесненными."""
        msg = self._next(evt)
        try:
            self._tlm_q.put(msg, timeout=5.0)
        except Full:
            with contextlib.suppress(Empty):
                self._tlm_q.get_nowait()
            with contextlib.suppress(Full):
                self._tlm_q.put_nowait(msg)
        except (OSError, ValueError) as exc:
            _LOG.error("tlm_q недоступна (reliable): %r", exc)

    def _set_state(self, state: EngineState, detail: str = "") -> None:
        self._state = state
        run_id = self._run.run_id if self._run else None
        self._send_reliable(EvtState(run_id=run_id, state=state, detail=detail))

    # ------------------------- мост cmd_q -> asyncio ------------------------- #
    def _pump_commands(self, loop: asyncio.AbstractEventLoop) -> None:
        while not self._pump_stop.is_set():
            try:
                msg = self._cmd_q.get(timeout=0.2)
            except Empty:
                continue
            except (EOFError, OSError):
                break
            with contextlib.suppress(RuntimeError):  # loop уже закрыт при выходе
                loop.call_soon_threadsafe(self._inbox.put_nowait, msg)

    def _on_signal(self, sig: signal.Signals) -> None:
        _LOG.info("получен сигнал %s, graceful shutdown", sig.name)
        self._inbox.put_nowait(CmdShutdown(reason=f"signal:{sig.name}"))

    # ------------------------- главный цикл ------------------------- #
    async def serve(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._on_signal, sig)

        pump = threading.Thread(target=self._pump_commands, args=(loop,), daemon=True)
        pump.start()

        self._send_reliable(
            EvtReady(
                pid=os.getpid(),
                python=platform.python_version(),
                plugins=self._manager.ids(),
                proto_version=PROTO_VERSION,
            )
        )
        self._telemetry_task = asyncio.create_task(self._telemetry_loop(), name="telemetry")

        try:
            while True:
                if self._shutdown.is_set() and self._runner is None:
                    break
                try:
                    cmd = await asyncio.wait_for(self._inbox.get(), timeout=0.2)
                except TimeoutError:
                    continue
                await self._dispatch(cmd)
                if self._shutdown.is_set():
                    await self._shutdown_run()
                    break
        finally:
            await self._cleanup()

    async def _dispatch(self, cmd: Command) -> None:
        match cmd:
            case CmdStart():
                await self._handle_start(cmd)
            case CmdStop():
                self._handle_stop(cmd)
            case CmdReset():
                self._handle_reset(cmd)
            case CmdShutdown():
                self._shutdown.set()
                if self._run is not None and self._state in (
                    EngineState.PREPARING, EngineState.RUNNING
                ):
                    self._stop.set()
                    self._set_state(EngineState.STOPPING, cmd.reason)
            case CmdPing():
                self._send_reliable(EvtPong(nonce=cmd.nonce, pid=os.getpid()))
            case _:
                _LOG.warning("неизвестная команда: %r", cmd)

    # ------------------------- обработчики команд ------------------------- #
    async def _handle_start(self, cmd: CmdStart) -> None:
        if self._state in (EngineState.PREPARING, EngineState.RUNNING, EngineState.STOPPING):
            self._send_reliable(
                EvtError(run_id=cmd.run_id, code=ErrorCode.E_BUSY, message="тест уже выполняется")
            )
            return
        if cmd.run_id == self._last_finished_run_id:
            return  # идемпотентность повторного cmd.start

        try:
            cmd.test.validate()
            criteria = PassCriteria(**cmd.criteria)
        except (ValueError, TypeError) as exc:
            self._send_reliable(
                EvtError(run_id=cmd.run_id, code=ErrorCode.E_CONFIG, message=str(exc))
            )
            return

        self._telemetry_hz = cmd.telemetry_hz
        self._set_state(EngineState.PREPARING, f"plugin={cmd.plugin_id}")

        driver: BaseInterfaceDriver[Any] | None = None
        metrics: MetricsCollector | None = None
        try:
            driver = self._manager.create_driver(cmd.plugin_id, cmd.config)
            if cmd.test.packet_size > driver.capabilities.max_payload_bytes:
                raise ConfigValidationError(
                    f"packet_size {cmd.test.packet_size} > лимита драйвера "
                    f"{driver.capabilities.max_payload_bytes}"
                )
            generator = PatternGenerator(
                cmd.test.pattern, cmd.test.packet_size, seed=cmd.test.seed
            )
            parser = StreamParser(max_payload_bytes=cmd.test.packet_size)
            link = driver.link_budget()
            metrics = MetricsCollector(
                link=link,
                loss_model=LossModel.SEQUENCE if cmd.test.mode is TestMode.STREAM else LossModel.RESPONSE,
                frame_overhead_bytes=FRAME_OVERHEAD,
                seq_bits=_SEQ_BITS,
                seq_window=_SEQ_WINDOW,
            )
            metrics.start(
                run_id=cmd.run_id,
                criteria=criteria,
                planned_packets=cmd.test.count,
                planned_duration_s=cmd.test.duration_s,
            )
            await driver.open()
        except Exception as exc:
            code = _code_for(exc)
            self._send_reliable(
                EvtError(
                    run_id=cmd.run_id, code=code, message=str(exc),
                    traceback=traceback.format_exc() if code is ErrorCode.E_INTERNAL else None,
                )
            )
            if driver is not None:
                await driver.close()
            self._set_state(EngineState.FAILED, str(exc))
            snap = (metrics or self._metrics).snapshot(state=EngineState.FAILED)
            self._send_reliable(
                EvtFinished(
                    run_id=cmd.run_id, reason=FinishReason.ERROR,
                    report={"metrics": snap.to_dict(), "error": str(exc), "code": str(code)},
                )
            )
            self._last_finished_run_id = cmd.run_id
            self._set_state(EngineState.IDLE)
            return

        assert driver is not None and metrics is not None
        bits_per_byte = link.bits_per_byte if link else 8.0
        extra_bits = link.extra_bits_per_frame if link else 0.0
        wire_bits = (cmd.test.packet_size + FRAME_OVERHEAD) * bits_per_byte + extra_bits
        rate: float | None = None
        if cmd.test.mode is not TestMode.ECHO:
            if cmd.test.rate_limit_bps is not None:
                rate = float(cmd.test.rate_limit_bps)
            elif link is not None:
                rate = link.line_bitrate_bps  # защита TX-буфера UART по умолчанию

        ctx = _RunContext(
            run_id=cmd.run_id,
            plugin_id=cmd.plugin_id,
            config=dict(cmd.config),
            spec=cmd.test,
            criteria=criteria,
            driver=driver,
            generator=generator,
            parser=parser,
            metrics=metrics,
            pacer=_TokenBucket(rate, wire_bits * 4) if rate else None,
            wire_bits_per_frame=wire_bits,
            started_wall_ns=time.time_ns(),
        )
        self._run = ctx
        self._metrics = metrics
        self._stop.clear()
        self._set_state(EngineState.RUNNING, f"mode={cmd.test.mode}")
        self._runner = asyncio.create_task(self._run_wrapper(ctx), name=f"run:{cmd.run_id}")

    def _handle_stop(self, cmd: CmdStop) -> None:
        ctx = self._run
        if ctx is None or cmd.run_id != ctx.run_id:
            return  # идемпотентный stop чужого/завершённого прогона
        if self._state not in (EngineState.PREPARING, EngineState.RUNNING):
            return
        ctx.drain_timeout_s = cmd.drain_timeout_s
        self._stop.set()
        self._set_state(EngineState.STOPPING, "cmd.stop")

    def _handle_reset(self, cmd: CmdReset) -> None:
        if self._state in (EngineState.PREPARING, EngineState.RUNNING, EngineState.STOPPING):
            self._send_reliable(
                EvtError(run_id=cmd.run_id, code=ErrorCode.E_BUSY, message="сброс невозможен во время теста")
            )
            return
        self._metrics.reset()
        snap = self._metrics.snapshot(state=EngineState.IDLE)
        self._send_lossy(EvtSnapshot(run_id="", seq=snap.snapshot_seq, state=EngineState.IDLE, metrics=snap))
        self._set_state(EngineState.IDLE, "reset")

    async def _shutdown_run(self) -> None:
        if self._runner is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(asyncio.shield(self._runner), timeout=5.0)

    # ------------------------- исполнение прогона ------------------------- #
    async def _run_wrapper(self, ctx: _RunContext) -> None:
        try:
            async with asyncio.TaskGroup() as tg:
                tg.create_task(self._rx_loop(ctx), name="rx")
                if ctx.spec.mode is TestMode.ECHO:
                    tg.create_task(self._echo_loop(ctx), name="echo")
                else:
                    tg.create_task(self._tx_loop(ctx), name="tx")
                    if ctx.spec.mode is TestMode.LOOPBACK:
                        tg.create_task(self._timeout_sweeper(ctx), name="sweep")
        except* asyncio.CancelledError:
            raise
        except* DriverError as eg:
            ctx.error = eg.exceptions[0]
            ctx.metrics.record_driver_error(repr(ctx.error))
        except* Exception as eg:
            ctx.error = eg.exceptions[0]
            ctx.metrics.record_driver_error(repr(ctx.error))
            _LOG.error("внутренняя ошибка прогона:\n%s", traceback.format_exc())
        finally:
            await self._finish_run(ctx)

    async def _finish_run(self, ctx: _RunContext) -> None:
        try:
            if self._state is EngineState.RUNNING:
                self._set_state(EngineState.STOPPING, "drain")
            ctx.metrics.stop()
            snap = ctx.metrics.snapshot(state=EngineState.FINISHED)
            if ctx.error is not None:
                reason = FinishReason.ERROR
            elif self._shutdown.is_set():
                reason = FinishReason.SHUTDOWN
            elif self._stop.is_set():
                reason = FinishReason.STOPPED
            else:
                reason = FinishReason.COMPLETED
            report: dict[str, Any] = {
                "metrics": snap.to_dict(),
                "meta": {
                    "proto_version": PROTO_VERSION,
                    "pid": os.getpid(),
                    "plugin_id": ctx.plugin_id,
                    "config": ctx.config,
                    "test": ctx.spec.to_dict(),
                    "criteria": asdict(ctx.criteria),
                    "driver": dict(ctx.driver.diagnostics()),
                    "started_wall_ns": ctx.started_wall_ns,
                    "finished_wall_ns": time.time_ns(),
                    "reason": str(reason),
                    "error": repr(ctx.error) if ctx.error else None,
                },
            }
            self._set_state(EngineState.FINISHED, str(reason))
            self._send_reliable(EvtFinished(run_id=ctx.run_id, reason=reason, report=report))
        finally:
            await ctx.driver.close()
            self._last_finished_run_id = ctx.run_id
            self._run = None
            self._runner = None
            self._stop.clear()
            self._set_state(EngineState.IDLE)

    # ------------------------- TX / RX / режимы ------------------------- #
    async def _send_all(self, driver: BaseInterfaceDriver[Any], frame: bytes) -> None:
        remaining = frame
        while remaining:
            written = await driver.send(remaining)
            if written <= 0:
                raise TransportIOError("driver.send() вернул 0 байт")
            remaining = remaining[written:]

    def _limits_reached(self, ctx: _RunContext, seq: int, start_ns: int) -> bool:
        if self._stop.is_set():
            return True
        if ctx.spec.count is not None and seq >= ctx.spec.count:
            return True
        if ctx.spec.duration_s is not None:
            if time.perf_counter_ns() - start_ns >= int(ctx.spec.duration_s * _NS):
                return True
        return False

    def _mark_tx_done(self, ctx: _RunContext) -> None:
        ctx.drain_deadline_ns = time.perf_counter_ns() + int(ctx.drain_timeout_s * _NS)
        ctx.tx_done.set()

    async def _tx_loop(self, ctx: _RunContext) -> None:
        """Loopback (pipelined, in-flight окно) и Stream (pacing)."""
        start_ns = time.perf_counter_ns()
        seq = 0
        try:
            while not self._limits_reached(ctx, seq, start_ns):
                if ctx.spec.mode is TestMode.LOOPBACK:
                    while len(ctx.pending) >= _MAX_IN_FLIGHT:
                        if self._stop.is_set():
                            return
                        await asyncio.sleep(0.001)
                if ctx.pacer is not None:
                    await ctx.pacer.consume(ctx.wire_bits_per_frame)
                payload = ctx.generator.payload_view(seq)
                frame = build_frame(seq, payload)
                t0 = time.perf_counter_ns()
                await self._send_all(ctx.driver, frame)
                ctx.metrics.record_tx(seq, len(payload), wire_bytes=len(frame), now_ns=t0)
                if ctx.spec.mode is TestMode.LOOPBACK:
                    ctx.pending[seq] = t0
                seq += 1
                if ctx.pacer is None:
                    await asyncio.sleep(0)  # уступаем loop, если нет pacing
        finally:
            self._mark_tx_done(ctx)

    async def _echo_loop(self, ctx: _RunContext) -> None:
        """Строгий ping-pong: send -> wait(seq) с timeout_ms -> точный RTT."""
        start_ns = time.perf_counter_ns()
        seq = 0
        timeout_ns = int(ctx.spec.timeout_ms * 1_000_000)
        try:
            while not self._limits_reached(ctx, seq, start_ns):
                payload = ctx.generator.payload_view(seq)
                frame = build_frame(seq, payload)
                t0 = time.perf_counter_ns()
                await self._send_all(ctx.driver, frame)
                ctx.metrics.record_tx(seq, len(payload), wire_bytes=len(frame), now_ns=t0)

                matched = False
                wait_deadline = t0 + timeout_ns
                while True:
                    remaining = (wait_deadline - time.perf_counter_ns()) / _NS
                    if remaining <= 0:
                        break
                    try:
                        rx = await asyncio.wait_for(ctx.rx_queue.get(), timeout=remaining)
                    except TimeoutError:
                        break
                    if rx.seq != seq:
                        self._record_frame(ctx, rx)  # поздний/чужой кадр
                        continue
                    mismatch = ctx.generator.verify(seq, rx.payload)
                    if mismatch is not None:
                        ctx.metrics.record_payload_mismatch(
                            seq, offset=mismatch.offset,
                            expected=mismatch.expected_context, actual=mismatch.actual_context,
                            wire_bytes=rx.wire_size, detail=mismatch.detail,
                        )
                    else:
                        ctx.metrics.record_rx(
                            seq, len(rx.payload), sent_at_ns=t0, wire_bytes=rx.wire_size
                        )
                    matched = True
                    break
                if not matched:
                    ctx.metrics.record_timeout(seq, detail=f"нет ответа за {ctx.spec.timeout_ms:.1f} мс")
                seq += 1
        finally:
            self._mark_tx_done(ctx)

    async def _rx_loop(self, ctx: _RunContext) -> None:
        while True:
            recv_timeout = _RECV_TIMEOUT
            if ctx.tx_done.is_set():
                remaining = (ctx.drain_deadline_ns - time.perf_counter_ns()) / _NS
                if remaining <= 0:
                    return
                recv_timeout = min(recv_timeout, remaining)
            chunk = await ctx.driver.receive(recv_timeout)
            if not chunk:
                continue
            self._apply_parse_result(ctx, ctx.parser.feed(chunk))

    def _apply_parse_result(self, ctx: _RunContext, result: ParseResult) -> None:
        if result.discarded_bytes:
            ctx.metrics.record_resync(result.discarded_bytes)
        for m in result.malformed:
            ctx.metrics.record_malformed(offset=m.offset, actual=m.preview, detail=m.reason)
        for e in result.crc_errors:
            ctx.metrics.record_crc_error(
                seq=e.seq, offset=e.offset, actual=e.payload,
                wire_bytes=FRAME_OVERHEAD + len(e.payload),
                detail=f"CRC: ожидалось 0x{e.expected_crc:04X}, получено 0x{e.actual_crc:04X}",
            )
        for frame in result.frames:
            if ctx.spec.mode is TestMode.ECHO:
                try:
                    ctx.rx_queue.put_nowait(frame)
                except asyncio.QueueFull:
                    with contextlib.suppress(asyncio.QueueEmpty):
                        ctx.rx_queue.get_nowait()
                    with contextlib.suppress(asyncio.QueueFull):
                        ctx.rx_queue.put_nowait(frame)
            else:
                self._record_frame(ctx, frame)

    def _record_frame(self, ctx: _RunContext, frame: Frame) -> None:
        sent_ns = ctx.pending.pop(frame.seq, None)
        mismatch = ctx.generator.verify(frame.seq, frame.payload)
        if mismatch is not None:
            ctx.metrics.record_payload_mismatch(
                frame.seq, offset=mismatch.offset,
                expected=mismatch.expected_context, actual=mismatch.actual_context,
                wire_bytes=frame.wire_size, detail=mismatch.detail,
            )
        else:
            ctx.metrics.record_rx(
                frame.seq, len(frame.payload), sent_at_ns=sent_ns, wire_bytes=frame.wire_size
            )

    async def _timeout_sweeper(self, ctx: _RunContext) -> None:
        timeout_ns = int(ctx.spec.timeout_ms * 1_000_000)
        while True:
            now = time.perf_counter_ns()
            for seq, sent in list(ctx.pending.items()):
                if now - sent >= timeout_ns:
                    del ctx.pending[seq]
                    ctx.metrics.record_timeout(seq, detail=f"ответ не получен за {ctx.spec.timeout_ms:.1f} мс")
            if ctx.tx_done.is_set():
                if not ctx.pending:
                    return
                if now >= ctx.drain_deadline_ns:
                    for seq in list(ctx.pending):
                        del ctx.pending[seq]
                        ctx.metrics.record_timeout(seq, detail="drain истёк, ответ не получен")
                    return
            await asyncio.sleep(_SWEEP_INTERVAL)

    # ------------------------- телеметрия / cleanup ------------------------- #
    async def _telemetry_loop(self) -> None:
        while not self._shutdown.is_set():
            await asyncio.sleep(1.0 / self._telemetry_hz)
            if self._state not in (EngineState.PREPARING, EngineState.RUNNING, EngineState.STOPPING):
                continue
            if not self._metrics.run_id:
                continue
            snap = self._metrics.snapshot(state=self._state)
            self._send_lossy(
                EvtSnapshot(run_id=snap.run_id, seq=snap.snapshot_seq, state=self._state, metrics=snap)
            )

    async def _cleanup(self) -> None:
        self._pump_stop.set()
        for task in (self._telemetry_task, self._runner):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        if self._run is not None:
            await self._run.driver.close()
        self._send_reliable(EvtBye(pid=os.getpid(), reason="engine exit"))
        with contextlib.suppress(Exception):
            self._tlm_q.close()
        _LOG.info("engine остановлен (pid=%d)", os.getpid())


# --------------------------------------------------------------------------- #
# Точка входа дочернего spawn-процесса
# --------------------------------------------------------------------------- #
def run_engine_process(cmd_q: CommandQueue, tlm_q: TelemetryQueue) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [engine:%(process)d] %(name)s: %(message)s",
        stream=sys.stderr,
    )
    engine = _Engine(cmd_q, tlm_q)
    try:
        asyncio.run(engine.serve())
    except KeyboardInterrupt:
        pass
    finally:
        _LOG.info("процесс engine завершается")