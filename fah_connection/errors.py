"""Общие ошибки контракта модульности FAH."""
from __future__ import annotations


class RegistryValidationError(ValueError):
    """Реестр modules.json или запись в нём не соответствует контракту."""


class ManifestError(RegistryValidationError):
    """module.yml не соответствует строгому контракту ядра (fail-closed)."""
