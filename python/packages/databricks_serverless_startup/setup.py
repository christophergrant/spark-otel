import json
import os
import pprint
from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py as _build_py

_BUILD_CONFIG_JSON_ENV = "PYSPARK_OTEL_SERVERLESS_STARTUP_BUILD_CONFIG_JSON"
_BUILD_CONFIG_FILE_ENV = "PYSPARK_OTEL_SERVERLESS_STARTUP_BUILD_CONFIG_FILE"
_CONFIG_MODULE_NAME = "databricks_serverless_otel_startup_config.py"


def _load_build_config():
    raw_json = os.getenv(_BUILD_CONFIG_JSON_ENV, "").strip()
    config_file = os.getenv(_BUILD_CONFIG_FILE_ENV, "").strip()
    if raw_json and config_file:
        raise RuntimeError(
            f"Set only one of {_BUILD_CONFIG_JSON_ENV} or {_BUILD_CONFIG_FILE_ENV}"
        )
    if config_file:
        raw_json = Path(config_file).read_text(encoding="utf-8")
    if not raw_json:
        return None
    value = json.loads(raw_json)
    if not isinstance(value, dict):
        raise RuntimeError("Serverless startup build config must be a JSON object")
    return {str(key): item for key, item in value.items() if item is not None}


class build_py(_build_py):
    """Copy the startup .pth file into the wheel root (site-packages)."""

    def run(self):
        super().run()
        source = Path(__file__).with_name("databricks_serverless_otel_startup.pth")
        target = Path(self.build_lib) / source.name
        self.mkpath(str(target.parent))
        self.copy_file(str(source), str(target))

        build_config = _load_build_config()
        config_target = Path(self.build_lib) / _CONFIG_MODULE_NAME
        if build_config is not None:
            rendered = (
                "# Generated at wheel build time by databricks-serverless-otel-startup.\n"
                "INSTALL_KWARGS = "
                + pprint.pformat(build_config, sort_dicts=True)
                + "\n"
            )
            config_target.write_text(rendered, encoding="utf-8")
        elif config_target.exists():
            config_target.unlink()


setup(
    py_modules=["databricks_serverless_otel_startup"],
    cmdclass={"build_py": build_py},
)
