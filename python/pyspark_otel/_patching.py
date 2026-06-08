from __future__ import annotations

import inspect
from collections.abc import Callable, MutableSequence
from typing import Any

OriginalPatch = tuple[Any, str, Any]


def restore_originals(originals: MutableSequence[OriginalPatch], *, ignore_errors: bool = False) -> None:
    for obj, attr, original in reversed(originals):
        try:
            setattr(obj, attr, original)
        except Exception:
            if not ignore_errors:
                raise
    originals.clear()


def patch_method(
    target: Any,
    method_name: str,
    wrapper_factory: Callable[[Callable[..., Any]], Callable[..., Any]],
    *,
    marker: str,
    originals: MutableSequence[OriginalPatch],
    descriptor_aware: bool = True,
) -> bool:
    raw = (
        inspect.getattr_static(target, method_name, None)
        if descriptor_aware
        else getattr(target, method_name, None)
    )
    if raw is None:
        return False

    descriptor_type = type(raw) if descriptor_aware and isinstance(raw, (classmethod, staticmethod)) else None
    original = raw.__func__ if descriptor_type is not None else raw

    if not callable(original) or getattr(original, marker, False):
        return False

    wrapped = wrapper_factory(original)
    setattr(wrapped, marker, True)
    patched = descriptor_type(wrapped) if descriptor_type is not None else wrapped
    originals.append((target, method_name, raw))
    setattr(target, method_name, patched)
    return True
