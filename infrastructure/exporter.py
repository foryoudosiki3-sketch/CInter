"""
infrastructure/exporter.py — экспорт отчётов прогонов (evt.finished.report).

Хранение: reports/<run_id>.json + индекс index.json (последние N записей,
атомарная запись через os.replace). Форматы выгрузки: JSON (полный отчёт)
и CSV (плоская таблица метрик + блок первых <=50 ошибок). Источник полей —
MetricsSnapshot.to_dict(), внешних зависимостей нет.
"""

from __future__ import annotations

import contextlib
import csv
import io
import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any, Final

__all__ = ["ReportExporter", "ReportNotFoundError"]

_LOG: Final[logging.Logger] = logging.getLogger("wired.exporter")
_MAX_INDEX: Final[int] = 100
_ID_RE_SAFE: Final[str] = "-_"

# Порядок и подписи колонок CSV (метрики уровня прогона).
CSV_COLUMNS: Final[tuple[tuple[str, str], ...]] = (
    ("run_id", "run_id"),
    ("finished_wall_ns", "finished_wall_ns"),
    ("plugin_id", "plugin"),
    ("mode", "mode"),
    ("pattern", "pattern"),
    ("packet_size", "packet_size"),
    ("verdict", "verdict"),
    ("reason", "reason"),
    ("tx_packets", "tx_packets"),
    ("rx_packets", "rx_packets"),
    ("expected_packets", "expected_packets"),
    ("lost_packets", "lost_packets"),
    ("loss_pct", "loss_pct"),
    ("crc_errors", "crc_errors"),
    ("payload_mismatch_errors", "payload_mismatch"),
    ("malformed_frames", "malformed_frames"),
    ("timeouts", "timeouts"),
    ("duplicates", "duplicates"),
    ("out_of_order", "out_of_order"),
    ("rtt_min_ms", "rtt_min_ms"),
    ("rtt_avg_ms", "rtt_avg_ms"),
    ("rtt_max_ms", "rtt_max_ms"),
    ("rtt_p50_ms", "rtt_p50_ms"),
    ("rtt_p95_ms", "rtt_p95_ms"),
    ("rtt_p99_ms", "rtt_p99_ms"),
    ("rtt_jitter_ms", "jitter_ms"),
    ("tx_goodput_bps", "tx_goodput_bps"),
    ("rx_goodput_bps", "rx_goodput_bps"),
    ("line_bitrate_bps", "line_bitrate_bps"),
    ("utilization", "utilization"),
    ("elapsed_s", "elapsed_s"),
    ("errors_total", "errors_total"),
    ("verdict_reasons", "verdict_reasons"),
)

ERROR_COLUMNS: Final[tuple[str, ...]] = (
    "index", "kind", "elapsed_s", "seq", "offset",
    "expected_hex", "actual_hex", "detail",
)


class ReportNotFoundError(FileNotFoundError):
    """Отчёт с таким run_id отсутствует."""


def _sanitize(run_id: str) -> str:
    return "".join(c for c in run_id if c.isalnum() or c in _ID_RE_SAFE)[:128]


class ReportExporter:
    """Атомарная запись и чтение отчётов."""

    def __init__(self, directory: str | Path = "reports") -> None:
        self._dir = Path(directory)
        self._dir.mkdir(parents=True, exist_ok=True)

    @property
    def directory(self) -> Path:
        return self._dir

    # ------------------------- запись ------------------------- #
    def save(self, run_id: str, report: dict[str, Any]) -> Path:
        safe = _sanitize(run_id) or "unknown"
        path = self._dir / f"{safe}.json"
        payload = {**report, "run_id": run_id}
        tmp_fd, tmp_name = tempfile.mkstemp(dir=self._dir, suffix=".tmp")
        try:
            with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, default=str)
            os.replace(tmp_name, path)
        except Exception:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
            raise
        self._update_index(safe, payload)
        _LOG.info("отчёт сохранён: %s", path)
        return path

    def _update_index(self, run_id: str, report: dict[str, Any]) -> None:
        index_path = self._dir / "index.json"
        entries: list[dict[str, Any]] = []
        try:
            with open(index_path, encoding="utf-8") as fh:
                loaded = json.load(fh)
            if isinstance(loaded, list):
                entries = [e for e in loaded if e.get("run_id") != run_id]
        except (OSError, ValueError):
            entries = []
        metrics: dict[str, Any] = report.get("metrics") or {}
        meta: dict[str, Any] = report.get("meta") or {}
        entries.insert(
            0,
            {
                "run_id": run_id,
                "verdict": metrics.get("verdict"),
                "reason": meta.get("reason"),
                "plugin_id": meta.get("plugin_id"),
                "finished_wall_ns": meta.get("finished_wall_ns"),
                "file": f"{run_id}.json",
            },
        )
        del entries[_MAX_INDEX:]
        try:
            with open(index_path, "w", encoding="utf-8") as fh:
                json.dump(entries, fh, ensure_ascii=False)
        except OSError as exc:  # pragma: no cover
            _LOG.warning("не удалось обновить индекс отчётов: %r", exc)

    # ------------------------- чтение ------------------------- #
    def load(self, run_id: str) -> dict[str, Any]:
        path = self._dir / f"{_sanitize(run_id)}.json"
        if not path.is_file():
            raise ReportNotFoundError(f"отчёт {run_id!r} не найден")
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)

    def list_runs(self) -> list[dict[str, Any]]:
        try:
            with open(self._dir / "index.json", encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, list) else []
        except (OSError, ValueError):
            return []

    # ------------------------- форматы ------------------------- #
    def to_json_bytes(self, run_id: str) -> bytes:
        report = self.load(run_id)
        return json.dumps(report, ensure_ascii=False, indent=2, default=str).encode("utf-8")

    def to_csv_bytes(self, run_id: str) -> bytes:
        report = self.load(run_id)
        metrics: dict[str, Any] = report.get("metrics") or {}
        meta: dict[str, Any] = report.get("meta") or {}
        test: dict[str, Any] = meta.get("test") or {}
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")

        writer.writerow(["# summary"])
        writer.writerow([label for _key, label in CSV_COLUMNS])
        row: list[Any] = []
        for key, _label in CSV_COLUMNS:
            value: Any
            if key == "run_id":
                value = run_id
            elif key == "verdict_reasons":
                value = "; ".join(metrics.get(key) or [])
            elif key in meta:
                value = meta[key]
            elif key in test:
                value = test[key]
            else:
                value = metrics.get(key)
            row.append("" if value is None else value)
        writer.writerow(row)

        writer.writerow([])
        writer.writerow(["# errors (last <=50)"])
        writer.writerow(list(ERROR_COLUMNS))
        for err in metrics.get("errors") or []:
            writer.writerow([err.get(col, "") for col in ERROR_COLUMNS])

        return buf.getvalue().encode("utf-8")
