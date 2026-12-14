"""hello-export: эталонный модуль шины FAH (jsonl-экспорт событий)."""

from .events import consume, healthcheck

__all__ = ["consume", "healthcheck"]
