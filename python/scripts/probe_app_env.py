"""Diagnostic: dump the Databricks Apps runtime env surface.

Usage inside a running Databricks App:
    - Paste this file into the app's source tree (e.g. as ``app_env.py``)
      and hit ``/env`` — or just run it as ``python probe_app_env.py`` from
      the app's container shell.

The output is the subset of ``os.environ`` that is relevant to the
``DatabricksAppResourceDetector``: anything starting with ``DATABRICKS_``
plus a handful of well-known cloud/region keys.

Paste the output back to the assistant so the detector's env key list can
be validated against runtime reality.
"""

from __future__ import annotations

import json
import os
import sys


PREFIXES = ("DATABRICKS_", "DB_", "MLFLOW_")
EXTRA_KEYS = (
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "GOOGLE_CLOUD_REGION",
    "AZURE_REGION",
    "HOSTNAME",
    "PORT",
)


def collect() -> dict[str, str]:
    picked: dict[str, str] = {}
    for k, v in os.environ.items():
        if k.startswith(PREFIXES) or k in EXTRA_KEYS:
            picked[k] = v
    # Redact OAuth client secret if present.
    for k in list(picked):
        if "SECRET" in k or "TOKEN" in k or "PASSWORD" in k:
            picked[k] = "***REDACTED***"
    return dict(sorted(picked.items()))


def main() -> int:
    print(json.dumps(collect(), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
