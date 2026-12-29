"""
infrastructure/infrastructure — см. путь ниже: infrastructure/plugin_manager.py

[Creator] Динамическое обнаружение, безопасная загрузка и валидация плагинов,
экспорт JSON Schema и списка устройств для UI.

Гарантии:
  * падение одного плагина не ломает старт приложения (ошибка копится в отчёт);
  * загружаются только .py внутри доверенных каталогов, без выхода по symlink
    и без world-writable файлов;
  * контракт проверяется ДО попадания плагина в реестр (в т.ч. генерируемость
    JSON Schema — рекурсивные/битые схемы отсекаются на старте);
  * $ref схемы разворачиваются локально: Vanilla JS-рендерер форм не обязан
    уметь резолвить ссылки.

Модуль не зависит от FastAPI: используется и родителем, и spawn-ребёнком.
"""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import inspect
import logging
import pkgutil
import re
import stat
import sys
import threading
import time
import traceback
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass
from functools import lru_cache
from pathlib import Path
from types import ModuleType
from typing import Any, Final, Literal

from pydantic import BaseModel, Field

from plugins.base import (
    BaseInterfaceConfig,
    BaseInterfaceDriver,
    ConfigValidationError,
    DriverCapabilities,
    DriverError,
    InterfaceKind,
    PluginDescriptor,
    PortInfo,
)

__all__ = [
    "DeviceDiscoveryReport",
    "LoadedPlugin",
    "LoadReport",
    "PluginInfoDTO",
    "PluginLoadError",
    "PluginManager",
    "UnknownPluginError",
    "default_manager",
]

_LOG: Final[logging.Logger] = logging.getLogger("wired.plugins.manager")
_MODULE_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_PLUGIN_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z][a-z0-9_]{1,31}$")
_SKIP_MODULES: Final[frozenset[str]] = frozenset({"base", "__init__"})
_MAX_SOURCE_BYTES: Final[int] = 2 * 1024 * 1024


class UnknownPluginError(DriverError, KeyError):
    """Запрошен несуществующий plugin_id (E_UNKNOWN_PLUGIN)."""

    def __str__(self) -> str:  # KeyError.__str__ добавляет кавычки — убираем
        return self.args[0] if self.args else "unknown plugin"


class PluginContractError(DriverError):
    """Класс в файле плагина не удовлетворяет контракту BaseInterfaceDriver."""


# --------------------------------------------------------------------------- #
# DTO / отчёты
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class PluginLoadError:
    module: str
    path: str | None
    stage: Literal["io", "import", "contract", "duplicate", "schema"]
    error: str
    traceback: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class LoadedPlugin:
    descriptor: PluginDescriptor
    driver_cls: type[BaseInterfaceDriver[Any]]
    module: str
    path: Path
    flat_schema: dict[str, Any]


@dataclass(frozen=True, slots=True)
class LoadReport:
    loaded: tuple[str, ...]
    errors: tuple[PluginLoadError, ...]
    duration_ms: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "loaded": list(self.loaded),
            "errors": [e.to_dict() for e in self.errors],
            "duration_ms": self.duration_ms,
        }


@dataclass(frozen=True, slots=True)
class DeviceDiscoveryReport:
    ports: tuple[PortInfo, ...]
    errors: tuple[tuple[str, str], ...]
    duration_ms: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "ports": [p.to_dict() for p in self.ports],
            "errors": [{"plugin_id": pid, "error": msg} for pid, msg in self.errors],
            "duration_ms": self.duration_ms,
        }


class PluginInfoDTO(BaseModel):
    """Готовый ответ для GET /api/plugins (response_model FastAPI)."""

    plugin_id: str
    display_name: str
    kind: InterfaceKind
    description: str
    api_version: int
    capabilities: dict[str, Any]
    config_schema: dict[str, Any]
    supports_discovery: bool
    required_capabilities: tuple[str, ...] = Field(default=())

    @classmethod
    def from_loaded(cls, plugin: LoadedPlugin) -> PluginInfoDTO:
        d = plugin.descriptor
        return cls(
            plugin_id=d.plugin_id,
            display_name=d.display_name,
            kind=d.kind,
            description=d.description,
            api_version=d.api_version,
            capabilities={**asdict(d.capabilities), "half_duplex": d.capabilities.half_duplex},
            config_schema=plugin.flat_schema,
            supports_discovery=d.supports_discovery,
            required_capabilities=d.capabilities.required_capabilities,
        )


# --------------------------------------------------------------------------- #
# Утилиты схем
# --------------------------------------------------------------------------- #
def _lookup_ref(root: Mapping[str, Any], ref: str) -> Mapping[str, Any] | None:
    node: Any = root
    for part in ref.removeprefix("#/").split("/"):
        key = part.replace("~1", "/").replace("~0", "~")
        if not isinstance(node, Mapping) or key not in node:
            return None
        node = node[key]
    return node if isinstance(node, Mapping) else None


def _has_ref(node: Any) -> bool:
    if isinstance(node, Mapping):
        return "$ref" in node or any(_has_ref(v) for v in node.values())
    if isinstance(node, list):
        return any(_has_ref(v) for v in node)
    return False


def flatten_schema(schema: Mapping[str, Any]) -> dict[str, Any]:
    """Разворачивает локальные $ref (#/$defs/...) для тупого JS-рендерера форм.

    Рекурсивные схемы (self-reference) не разворачиваются — узел остаётся с $ref,
    чтобы не уйти в бесконечную展开了. Порядок полей сохраняется, плюс явный
    ui:order для детерминированной отрисовки.
    """
    root: dict[str, Any] = dict(schema)

    def resolve(node: Any, active: frozenset[str]) -> Any:
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/"):
                if ref in active:
                    return node
                target = _lookup_ref(root, ref)
                if target is None:
                    _LOG.warning("неразрешимая ссылка схемы: %s", ref)
                    return node
                merged = {**target, **{k: v for k, v in node.items() if k != "$ref"}}
                return resolve(merged, active | {ref})
            return {k: resolve(v, active) for k, v in node.items()}
        if isinstance(node, list):
            return [resolve(v, active) for v in node]
        return node

    out: dict[str, Any] = resolve(root, frozenset())
    if "$defs" in out and not _has_ref(out):
        out.pop("$defs", None)
    props = out.get("properties")
    if isinstance(props, dict):
        out.setdefault("ui:order", list(props))
    return out


# --------------------------------------------------------------------------- #
# Менеджер
# --------------------------------------------------------------------------- #
class PluginManager:
    """Реестр драйверов. Потокобезопасен, идемпотентен, переживает битые плагины."""

    def __init__(
        self,
        *,
        package: str = "plugins",
        extra_dirs: Sequence[Path] = (),
        discover_timeout_s: float = 3.0,
        strict: bool = False,
        logger: logging.Logger | None = None,
    ) -> None:
        self._package = package
        self._extra_dirs = tuple(Path(p) for p in extra_dirs)
        self._discover_timeout_s = discover_timeout_s
        self._strict = strict
        self._log = logger or _LOG
        self._lock = threading.RLock()
        self._plugins: dict[str, LoadedPlugin] = {}
        self._errors: list[PluginLoadError] = []
        self._modules: dict[str, ModuleType] = {}
        self._loaded_once = False

    # ---------------------------- загрузка ---------------------------- #
    def load(self, *, force: bool = False) -> LoadReport:
        with self._lock:
            if self._loaded_once and not force:
                return LoadReport(tuple(self._plugins), tuple(self._errors), 0.0)

            t0 = time.perf_counter()
            self._plugins.clear()
            self._errors.clear()

            for module_name, path, root, dotted in self._iter_candidates():
                self._load_one(module_name, path, root, dotted, force=force)

            self._loaded_once = True
            report = LoadReport(
                loaded=tuple(self._plugins),
                errors=tuple(self._errors),
                duration_ms=(time.perf_counter() - t0) * 1000.0,
            )
            self._log.info(
                "плагины загружены: %s (%.1f мс), ошибок: %d",
                ", ".join(report.loaded) or "—",
                report.duration_ms,
                len(report.errors),
            )
            if self._strict and report.errors:
                raise PluginContractError(f"ошибки загрузки плагинов: {[e.error for e in report.errors]}")
            return report

    def _iter_candidates(self) -> Iterator[tuple[str, Path, Path, str | None]]:
        """(имя модуля, путь к .py, доверенный корень, dotted-имя для import)."""
        try:
            pkg = importlib.import_module(self._package)
        except Exception as exc:  # noqa: BLE001
            self._fail(self._package, None, "import", f"пакет плагинов недоступен: {exc!r}")
        else:
            paths = list(getattr(pkg, "__path__", []))
            for root_str in paths:
                root = Path(root_str).resolve()
                for info in pkgutil.iter_modules([str(root)]):
                    if info.ispkg or info.name in _SKIP_MODULES or info.name.startswith("_"):
                        continue
                    if not _MODULE_RE.match(info.name):
                        self._fail(info.name, str(root / f"{info.name}.py"), "io", "недопустимое имя модуля")
                        continue
                    yield info.name, root / f"{info.name}.py", root, f"{self._package}.{info.name}"

        for directory in self._extra_dirs:
            root = directory.resolve()
            if not root.is_dir():
                self._fail(str(directory), None, "io", "extra_dir не существует")
                continue
            for path in sorted(root.glob("*.py")):
                name = path.stem
                if name in _SKIP_MODULES or name.startswith("_") or not _MODULE_RE.match(name):
                    continue
                yield name, path, root, None

    def _load_one(
        self,
        name: str,
        path: Path,
        root: Path,
        dotted: str | None,
        *,
        force: bool,
    ) -> None:
        safe_path = self._check_path(name, path, root)
        if safe_path is None:
            return
        try:
            module = self._import_module(name, safe_path, dotted, force=force)
        except Exception as exc:  # noqa: BLE001 - изоляция сбоя плагина
            self._fail(name, str(safe_path), "import", repr(exc), traceback.format_exc())
            return

        found = 0
        for attr_name, obj in vars(module).items():
            if attr_name.startswith("_") or not inspect.isclass(obj):
                continue
            if not issubclass(obj, BaseInterfaceDriver) or obj is BaseInterfaceDriver:
                continue
            if obj.__module__ != module.__name__:  # реэкспорт импортом — не наш плагин
                continue
            if self._register(obj, module.__name__, safe_path):
                found += 1

        if found == 0:
            self._fail(name, str(safe_path), "contract", "в модуле не найдено ни одного конкретного драйвера")

    def _check_path(self, name: str, path: Path, root: Path) -> Path | None:
        try:
            resolved = path.resolve(strict=True)
        except OSError as exc:
            self._fail(name, str(path), "io", f"путь недоступен: {exc!r}")
            return None
        if not resolved.is_relative_to(root):
            self._fail(name, str(path), "io", "symlink выходит за пределы каталога плагинов")
            return None
        st = resolved.stat()
        if not stat.S_ISREG(st.st_mode):
            self._fail(name, str(resolved), "io", "не обычный файл")
            return None
        if st.st_mode & stat.S_IWOTH:
            self._fail(name, str(resolved), "io", "world-writable файл плагина отклонён")
            return None
        if st.st_size > _MAX_SOURCE_BYTES:
            self._fail(name, str(resolved), "io", "файл плагина аномально большого размера")
            return None
        return resolved

    def _import_module(self, name: str, path: Path, dotted: str | None, *, force: bool) -> ModuleType:
        if dotted is not None:
            if force and dotted in sys.modules:
                module = importlib.reload(sys.modules[dotted])
            else:
                module = importlib.import_module(dotted)
        else:
            synthetic = f"wired_ext_plugins.{name}"
            if force and synthetic in sys.modules:
                module = importlib.reload(sys.modules[synthetic])
            else:
                spec = importlib.util.spec_from_file_location(synthetic, path)
                if spec is None or spec.loader is None:
                    raise ImportError(f"не удалось построить spec для {path}")
                module = importlib.util.module_from_spec(spec)
                sys.modules[synthetic] = module
                try:
                    spec.loader.exec_module(module)
                except Exception:
                    sys.modules.pop(synthetic, None)
                    raise
        self._modules[module.__name__] = module
        return module

    # ---------------------------- контракт ---------------------------- #
    def _register(self, cls: type[BaseInterfaceDriver[Any]], module: str, path: Path) -> bool:
        try:
            self._check_contract(cls)
            descriptor = cls.descriptor()
            flat = flatten_schema(descriptor.config_schema)
        except Exception as exc:  # noqa: BLE001
            self._fail(module, str(path), "contract", f"{cls.__name__}: {exc}", traceback.format_exc())
            return False

        existing = self._plugins.get(descriptor.plugin_id)
        if existing is not None and existing.driver_cls is not cls:
            self._fail(
                module,
                str(path),
                "duplicate",
                f"plugin_id={descriptor.plugin_id!r} уже занят {existing.module}.{existing.descriptor.class_name}",
            )
            return False

        self._plugins[descriptor.plugin_id] = LoadedPlugin(descriptor, cls, module, path, flat)
        self._log.debug("зарегистрирован плагин %s (%s)", descriptor.plugin_id, cls.__name__)
        return True

    @staticmethod
    def _check_contract(cls: type[BaseInterfaceDriver[Any]]) -> None:
        if inspect.isabstract(cls):
            raise PluginContractError(f"не реализованы абстрактные методы: {sorted(cls.__abstractmethods__)}")
        if not isinstance(cls.plugin_id, str) or not _PLUGIN_ID_RE.match(cls.plugin_id):
            raise PluginContractError(f"некорректный plugin_id: {cls.plugin_id!r}")
        if not isinstance(cls.kind, InterfaceKind):
            raise PluginContractError(f"kind должен быть InterfaceKind, получено {cls.kind!r}")
        if not isinstance(cls.capabilities, DriverCapabilities):
            raise PluginContractError("capabilities должен быть экземпляром DriverCapabilities")
        model = cls.config_model
        if not inspect.isclass(model) or not issubclass(model, BaseInterfaceConfig):
            raise PluginContractError("config_model должен наследовать BaseInterfaceConfig")
        schema = model.model_json_schema()  # падающие/рекурсивные схемы ловим на старте
        if not isinstance(schema, dict) or "properties" not in schema:
            raise PluginContractError("model_json_schema() не вернул объектную схему с properties")
        if cls.api_version <= 0:
            raise PluginContractError("api_version должен быть положительным")

    def _fail(
        self,
        module: str,
        path: str | None,
        stage: Literal["io", "import", "contract", "duplicate", "schema"],
        error: str,
        tb: str | None = None,
    ) -> None:
        self._errors.append(PluginLoadError(module, path, stage, error, tb))
        self._log.error("плагин %s [%s]: %s", module, stage, error)

    # ---------------------------- публичный API ---------------------------- #
    @property
    def errors(self) -> tuple[PluginLoadError, ...]:
        with self._lock:
            return tuple(self._errors)

    def ids(self) -> tuple[str, ...]:
        self.load()
        with self._lock:
            return tuple(self._plugins)

    def get(self, plugin_id: str) -> LoadedPlugin:
        self.load()
        with self._lock:
            try:
                return self._plugins[plugin_id]
            except KeyError:
                raise UnknownPluginError(f"плагин {plugin_id!r} не найден") from None

    def schema(self, plugin_id: str) -> dict[str, Any]:
        return self.get(plugin_id).flat_schema

    def catalog(self) -> tuple[PluginInfoDTO, ...]:
        self.load()
        with self._lock:
            return tuple(
                PluginInfoDTO.from_loaded(p)
                for p in sorted(self._plugins.values(), key=lambda x: x.descriptor.display_name)
            )

    def create_driver(self, plugin_id: str, raw_config: Mapping[str, Any]) -> BaseInterfaceDriver[Any]:
        """[Creator] Единственная точка инстанцирования драйверов (и в родителе, и в engine)."""
        plugin = self.get(plugin_id)
        config = plugin.driver_cls.validate_config(raw_config)  # -> ConfigValidationError
        try:
            return plugin.driver_cls(config)
        except DriverError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ConfigValidationError(f"{plugin_id}: конструктор драйвера упал: {exc!r}") from exc

    async def discover_devices(
        self,
        plugin_id: str | None = None,
        *,
        timeout_s: float | None = None,
    ) -> DeviceDiscoveryReport:
        """Параллельный опрос discover() у плагинов с таймаутом и дедупликацией."""
        self.load()
        timeout = timeout_s if timeout_s is not None else self._discover_timeout_s
        with self._lock:
            targets = (
                [self._plugins[plugin_id]] if plugin_id is not None else list(self._plugins.values())
            )
        if plugin_id is not None and not targets:
            raise UnknownPluginError(f"плагин {plugin_id!r} не найден")

        t0 = time.perf_counter()

        async def one(plugin: LoadedPlugin) -> tuple[tuple[PortInfo, ...], tuple[str, str] | None]:
            try:
                ports = await asyncio.wait_for(plugin.driver_cls.discover(), timeout=timeout)
                return tuple(ports), None
            except TimeoutError:
                return (), (plugin.descriptor.plugin_id, f"discover() превысил {timeout:.1f} с")
            except Exception as exc:  # noqa: BLE001
                return (), (plugin.descriptor.plugin_id, repr(exc))

        results = await asyncio.gather(*(one(p) for p in targets))

        seen: set[tuple[str, str]] = set()
        unique: list[PortInfo] = []
        errors: list[tuple[str, str]] = []
        for ports, err in results:
            if err is not None:
                errors.append(err)
            for port in ports:
                key = (str(port.kind), port.device)
                if key in seen:
                    continue
                seen.add(key)
                unique.append(port)

        unique.sort(key=lambda p: (str(p.kind), p.device))
        return DeviceDiscoveryReport(tuple(unique), tuple(errors), (time.perf_counter() - t0) * 1000.0)


@lru_cache(maxsize=1)
def default_manager() -> PluginManager:
    """Singleton для DI FastAPI и для spawn-ребёнка (в каждом процессе свой)."""
    return PluginManager()