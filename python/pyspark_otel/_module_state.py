"""Small adapters for module-local mutable state."""

from __future__ import annotations

from typing import Any


class ModuleProviderState:
    """Adapter for provider globals that remain visible as module attributes."""

    def __init__(self, module_globals: dict[str, Any], provider_attr: str) -> None:
        self._module_globals = module_globals
        self._provider_attr = provider_attr

    def current(self):
        return self._module_globals.get(self._provider_attr)

    def set(self, provider) -> None:
        self._module_globals[self._provider_attr] = provider
