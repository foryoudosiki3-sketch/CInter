"""
domain/generator.py — [Information Expert] Детерминированная генерация паттернов.

Горячий цикл без аллокаций: мастер-блок (64 КиБ) строится ОДИН раз, payload
для любого seq — zero-copy memoryview-срез кольца. Ожидаемый payload полностью
определяется (pattern, seed, seq, packet_size), поэтому верификация возможна
без хранения отправленных пакетов.

Схема позиционирования: пакет seq занимает байты
[seq*packet_size, (seq+1)*packet_size) бесконечного повторяющегося потока.
PRBS-блок генерируется random.Random(seed).randbytes() — Mersenne Twister
воспроизводим между запусками при одинаковом seed.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Final

from domain.ipc import PatternKind

__all__ = ["PatternGenerator", "PayloadMismatch"]

_DEFAULT_BLOCK: Final[int] = 1 << 16
_CONTEXT: Final[int] = 8  # байт контекста вокруг первого несовпадения


@dataclass(frozen=True, slots=True)
class PayloadMismatch:
    """Первое несовпадение payload с эталоном (для лога ошибок metrics)."""

    offset: int
    expected_byte: int | None
    actual_byte: int | None
    expected_context: bytes
    actual_context: bytes
    detail: str


class PatternGenerator:
    """Иммутабельный генератор на один прогон. Потокобезопасен (read-only)."""

    __slots__ = ("_pattern", "_seed", "_size", "_block_size", "_ring", "_view")

    def __init__(
        self,
        pattern: PatternKind,
        packet_size: int,
        *,
        seed: int = 0,
        block_size: int = _DEFAULT_BLOCK,
    ) -> None:
        if not 1 <= packet_size <= 65535:
            raise ValueError("packet_size должен быть 1..65535")
        if block_size < packet_size or block_size < 2 or block_size % 2:
            raise ValueError("block_size должен быть чётным, >= 2 и >= packet_size")

        self._pattern = pattern
        self._seed = seed
        self._size = packet_size
        self._block_size = block_size

        block: bytes
        match pattern:
            case PatternKind.ZEROS:
                block = bytes(block_size)
            case PatternKind.AA55:
                block = b"\xaa\x55" * (block_size // 2)
            case PatternKind.PRBS:
                block = random.Random(seed).randbytes(block_size)
            case _:
                raise ValueError(f"неизвестный паттерн: {pattern!r}")

        # Кольцо с запасом на хвост: срез [start:start+size] всегда непрерывен.
        self._ring: bytes = block + block[:packet_size]
        self._view: memoryview = memoryview(self._ring)

    @property
    def pattern(self) -> PatternKind:
        return self._pattern

    @property
    def seed(self) -> int:
        return self._seed

    @property
    def packet_size(self) -> int:
        return self._size

    def payload_view(self, seq: int) -> memoryview:
        """Zero-copy эталонный payload для seq (для построения кадра)."""
        start = (seq * self._size) % self._block_size
        return self._view[start : start + self._size]

    def payload(self, seq: int) -> bytes:
        """Копия эталонного payload (если вызывающему нужен именно bytes)."""
        return bytes(self.payload_view(seq))

    def verify(self, seq: int, data: bytes | memoryview) -> PayloadMismatch | None:
        """None => payload идентичен эталону. Иначе — первое несовпадение.

        Быстрый путь — C-level сравнение буферов; побайтовый поиск выполняется
        ТОЛЬКО на уже обнаруженном сбое (не в горячем цикле успешных пакетов).
        """
        expected = self.payload_view(seq)
        if len(data) == self._size and data == expected:
            return None

        if len(data) != self._size:
            offset = min(len(data), self._size)
            exp_b = expected[offset] if offset < self._size else None
            act_b = data[offset] if offset < len(data) else None
            return PayloadMismatch(
                offset=offset,
                expected_byte=exp_b,
                actual_byte=act_b,
                expected_context=bytes(expected[max(0, offset - _CONTEXT) : offset + _CONTEXT + 1]),
                actual_context=bytes(data[max(0, offset - _CONTEXT) : offset + _CONTEXT + 1]),
                detail=f"длина payload {len(data)} != ожидаемой {self._size}",
            )

        offset = 0
        for i, (a, b) in enumerate(zip(data, expected, strict=True)):
            if a != b:
                offset = i
                break
        lo = max(0, offset - _CONTEXT)
        hi = offset + _CONTEXT + 1
        return PayloadMismatch(
            offset=offset,
            expected_byte=expected[offset],
            actual_byte=data[offset],
            expected_context=bytes(expected[lo:hi]),
            actual_context=bytes(data[lo:hi]),
            detail=(
                f"offset {offset}: ожидалось 0x{expected[offset]:02X}, "
                f"получено 0x{data[offset]:02X}"
            ),
        )