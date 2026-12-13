"""Контракт модульности FAH: event-store, шина и реестр модулей."""

from __future__ import annotations

from typing import Any

__all__ = [
    "AppendResult",
    "EventBus",
    "EventStore",
    "EventStoreError",
    "EventValidationError",
    "ModuleRegistry",
    "ModuleResult",
    "PublishResult",
    "RegistryValidationError",
]

_LAZY = {
    "AppendResult": "fah_connection.event_store",
    "EventStore": "fah_connection.event_store",
    "EventStoreError": "fah_connection.event_store",
    "EventValidationError": "fah_connection.event_store",
    "EventBus": "fah_connection.bus",
    "PublishResult": "fah_connection.bus",
    "ModuleRegistry": "fah_connection.modules",
    "ModuleResult": "fah_connection.modules",
    "RegistryValidationError": "fah_connection.modules",
}


def __getattr__(name: str) -> Any:
    module_name = _LAZY.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    import importlib

    value = getattr(importlib.import_module(module_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
