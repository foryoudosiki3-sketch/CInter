"""
domain/framer.py — [Pure Fabrication] Бинарное кадрирование и потоковый парсер.

Кадр (little-endian):
    [SYNC 0xAA 0x55][LEN uint16][SEQ uint32][PAYLOAD LEN байт][CRC16 uint16]
CRC16/CCITT-FALSE (poly 0x1021, init 0xFFFF, xorout 0) считается по
LEN+SEQ+PAYLOAD (всё между SYNC и CRC).

Парсер — конечный автомат поверх bytearray:
  * поиск SYNC через C-level bytearray.find() (без побайтового read(1));
  * LEN > max_payload => ложная синхронизация: выброс 1 байта и ресинк;
  * мусор без SYNC выбрасывается целиком (кроме хвостового 0xAA);
  * буфер жёстко ограничен cap => защита от неограниченного роста;
  * CRC-ошибка: кадр потребляется целиком (LEN валиден), поиск следующей
    SYNC продолжается сразу за ним — осознанный размен против двойного учёта.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Final

__all__ = [
    "SYNC",
    "HEADER_SIZE",
    "CRC_SIZE",
    "FRAME_OVERHEAD",
    "MAX_PAYLOAD_BYTES",
    "Frame",
    "CrcErrorEvent",
    "MalformedEvent",
    "ParseResult",
    "StreamParser",
    "build_frame",
    "frame_wire_size",
    "crc16_ccitt",
]

SYNC: Final[bytes] = b"\xaa\x55"
_HEADER: Final[struct.Struct] = struct.Struct("<HI")   # LEN, SEQ
_CRC: Final[struct.Struct] = struct.Struct("<H")
HEADER_SIZE: Final[int] = len(SYNC) + _HEADER.size     # 8
CRC_SIZE: Final[int] = _CRC.size                       # 2
FRAME_OVERHEAD: Final[int] = HEADER_SIZE + CRC_SIZE    # 10
MAX_PAYLOAD_BYTES: Final[int] = 65535
_PREVIEW: Final[int] = 64
_SEQ_MASK: Final[int] = 0xFFFFFFFF


def _make_crc_table() -> tuple[int, ...]:
    table: list[int] = []
    for byte in range(256):
        crc = byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
        table.append(crc)
    return tuple(table)


_CRC_TABLE: Final[tuple[int, ...]] = _make_crc_table()


def crc16_ccitt(data: bytes | memoryview, init: int = 0xFFFF) -> int:
    """Инкрементальный CRC16/CCITT-FALSE (можно chaining по частям кадра)."""
    crc = init & 0xFFFF
    for b in data:
        crc = ((crc << 8) & 0xFFFF) ^ _CRC_TABLE[((crc >> 8) ^ b) & 0xFF]
    return crc


def frame_wire_size(payload_len: int) -> int:
    return FRAME_OVERHEAD + payload_len


def build_frame(seq: int, payload: bytes | memoryview) -> bytes:
    if not 0 <= seq <= _SEQ_MASK:
        raise ValueError("seq должен быть uint32")
    body = bytes(payload)
    if len(body) > MAX_PAYLOAD_BYTES:
        raise ValueError(f"payload > {MAX_PAYLOAD_BYTES} байт")
    header = _HEADER.pack(len(body), seq)
    crc = crc16_ccitt(header)
    crc = crc16_ccitt(body, crc)
    return SYNC + header + body + _CRC.pack(crc)


@dataclass(frozen=True, slots=True)
class Frame:
    seq: int
    payload: bytes

    @property
    def wire_size(self) -> int:
        return FRAME_OVERHEAD + len(self.payload)


@dataclass(frozen=True, slots=True)
class CrcErrorEvent:
    seq: int
    payload: bytes
    expected_crc: int
    actual_crc: int
    offset: int          # смещение поля CRC внутри кадра
    preview: bytes       # первые _PREVIEW байт сырого кадра


@dataclass(frozen=True, slots=True)
class MalformedEvent:
    reason: str
    offset: int
    preview: bytes


@dataclass(frozen=True, slots=True)
class ParseResult:
    frames: tuple[Frame, ...]
    crc_errors: tuple[CrcErrorEvent, ...]
    malformed: tuple[MalformedEvent, ...]
    discarded_bytes: int   # суммарно выброшено при ресинке/overflow


class StreamParser:
    """Не потокобезопасен намеренно: один экземпляр на один RX-цикл engine."""

    __slots__ = ("_buf", "_max_payload", "_cap")

    def __init__(self, max_payload_bytes: int = MAX_PAYLOAD_BYTES) -> None:
        if not 1 <= max_payload_bytes <= MAX_PAYLOAD_BYTES:
            raise ValueError(f"max_payload_bytes должен быть 1..{MAX_PAYLOAD_BYTES}")
        self._buf = bytearray()
        self._max_payload = max_payload_bytes
        # Запас на два максимальных кадра + хвост SYNC: буфер никогда не растёт
        # неограниченно, даже при сплошном мусоре в линии.
        self._cap = 2 * (HEADER_SIZE + max_payload_bytes + CRC_SIZE) + len(SYNC)

    @property
    def pending_bytes(self) -> int:
        return len(self._buf)

    def reset(self) -> None:
        self._buf.clear()

    def feed(self, chunk: bytes | memoryview) -> ParseResult:
        self._buf.extend(chunk)
        frames: list[Frame] = []
        crc_errors: list[CrcErrorEvent] = []
        malformed: list[MalformedEvent] = []
        discarded = 0
        buf = self._buf

        while True:
            idx = buf.find(SYNC)
            if idx < 0:
                # Сохраняем только хвостовой 0xAA — возможное начало SYNC.
                keep = 1 if buf and buf[-1] == SYNC[0] else 0
                drop = len(buf) - keep
                if drop > 0:
                    discarded += drop
                    del buf[:drop]
                break
            if idx > 0:
                discarded += idx
                del buf[:idx]
            if len(buf) < HEADER_SIZE:
                break

            length, seq = _HEADER.unpack_from(buf, len(SYNC))
            if length > self._max_payload:
                malformed.append(
                    MalformedEvent(
                        reason=f"LEN {length} > max {self._max_payload} (ложная SYNC)",
                        offset=len(SYNC),
                        preview=bytes(buf[:16]),
                    )
                )
                discarded += 1
                del buf[:1]
                continue

            total = HEADER_SIZE + length + CRC_SIZE
            if len(buf) < total:
                break  # ждём продолжение кадра; total <= cap по построению

            raw = bytes(buf[:total])
            payload = raw[HEADER_SIZE : HEADER_SIZE + length]
            expected = _CRC.unpack_from(raw, total - CRC_SIZE)[0]
            actual = crc16_ccitt(raw[len(SYNC) : total - CRC_SIZE])
            if actual == expected:
                frames.append(Frame(seq=seq, payload=payload))
            else:
                crc_errors.append(
                    CrcErrorEvent(
                        seq=seq,
                        payload=payload,
                        expected_crc=expected,
                        actual_crc=actual,
                        offset=total - CRC_SIZE,
                        preview=raw[:_PREVIEW],
                    )
                )
            del buf[:total]

        if len(buf) > self._cap:
            drop = len(buf) - self._cap
            discarded += drop
            del buf[:drop]

        return ParseResult(tuple(frames), tuple(crc_errors), tuple(malformed), discarded)