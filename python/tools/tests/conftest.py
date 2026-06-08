"""Test setup for repo-local tools."""

from __future__ import annotations

import sys
from pathlib import Path

_TOOLS_PATH = Path(__file__).resolve().parents[1]
if str(_TOOLS_PATH) not in sys.path:
    sys.path.insert(0, str(_TOOLS_PATH))

from tests.conftest import clean_otel_globals as clean_otel_globals  # noqa: E402,F401
from tests.conftest import otel_env as otel_env  # noqa: E402,F401
