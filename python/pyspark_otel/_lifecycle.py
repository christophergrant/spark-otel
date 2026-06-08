"""Small rollback helper for instrumentation setup paths."""

from __future__ import annotations

import logging
from collections.abc import Callable


class LifecycleTransaction:
    """LIFO rollback stack for setup code with partial side effects."""

    def __init__(self, *, logger: logging.Logger | None = None, context: str = "lifecycle rollback"):
        self._callbacks: list[Callable[[], None]] = []
        self._logger = logger or logging.getLogger("pyspark.otel.lifecycle")
        self._context = context
        self._committed = False

    def add(self, callback: Callable[[], None] | None) -> None:
        if callback is not None:
            self._callbacks.append(callback)

    def callback(self, function: Callable, *args, **kwargs) -> None:
        self.add(lambda: function(*args, **kwargs))

    def commit(self) -> None:
        self._committed = True
        self._callbacks.clear()

    def rollback(self) -> None:
        if self._committed:
            return
        while self._callbacks:
            callback = self._callbacks.pop()
            try:
                callback()
            except Exception:
                self._logger.debug("%s callback failed", self._context, exc_info=True)
