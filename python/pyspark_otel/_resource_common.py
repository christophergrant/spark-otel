from __future__ import annotations

import os
import re
from typing import Any
from urllib.parse import urlparse


def _clean_attr(value: Any) -> str:
    if value is None:
        return ""
    if type(value).__module__ == "unittest.mock":
        return ""
    text = str(value).strip()
    return text if text else ""


def _first_env(*keys: str) -> str:
    for key in keys:
        value = os.getenv(key)
        if value:
            cleaned = _clean_attr(value)
            if cleaned:
                return cleaned
    return ""


def _host_from_url(value: str) -> str:
    clean = str(value or "").strip().rstrip("/")
    if not clean:
        return ""
    parsed = urlparse(clean if "://" in clean else f"https://{clean}")
    return parsed.hostname or clean


def _normalize_workspace_url(value: str) -> str:
    clean = str(value or "").strip().rstrip("/")
    if not clean:
        return ""
    return clean if "://" in clean else f"https://{clean}"


_APPS_URL_CLOUD_RE = re.compile(r"\.(aws|azure|gcp)\.databricksapps\.com(?:/|$|:)", re.I)


def _cloud_from_app_url(url: str) -> str:
    if not url:
        return ""
    match = _APPS_URL_CLOUD_RE.search(url)
    return match.group(1).lower() if match else ""
