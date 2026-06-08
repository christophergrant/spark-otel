import os
import subprocess
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "install-databricks.sh"


def _run_install(tmp_path: Path, **env_overrides: str) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "OTEL_DATABRICKS_ROOT": str(tmp_path / "databricks"),
        "OTEL_SKIP_PYTHON": "true",
        **env_overrides,
    }
    return subprocess.run(
        ["bash", str(_SCRIPT)],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


def test_install_databricks_skips_listener_config_when_jar_missing(tmp_path):
    result = _run_install(tmp_path, OTEL_JAR_SOURCE=str(tmp_path / "missing.jar"))

    assert result.returncode == 0, result.stderr
    assert "JVM listener registration skipped" in result.stdout
    assert not (tmp_path / "databricks" / "driver" / "conf" / "spark-otel-listeners.conf").exists()


def test_install_databricks_fail_fast_rejects_missing_jar(tmp_path):
    result = _run_install(
        tmp_path,
        OTEL_FAIL_FAST="true",
        OTEL_JAR_SOURCE=str(tmp_path / "missing.jar"),
    )

    assert result.returncode == 1
    assert "ERROR: JAR not found" in result.stderr
    assert not (tmp_path / "databricks" / "driver" / "conf" / "spark-otel-listeners.conf").exists()


def test_install_databricks_writes_listener_config_only_after_jar_install(tmp_path):
    jar = tmp_path / "otel-spark-listener-assembly.jar"
    jar.write_bytes(b"fake jar")

    result = _run_install(
        tmp_path,
        OTEL_JAR_SOURCE=str(jar),
        PYSPARK_OTEL_AUTH_TOKEN="static-token",
    )

    assert result.returncode == 0, result.stderr
    installed_jar = tmp_path / "databricks" / "jars" / "otel-spark-listener-assembly.jar"
    conf_file = tmp_path / "databricks" / "driver" / "conf" / "spark-otel-listeners.conf"
    assert installed_jar.read_bytes() == b"fake jar"
    config = conf_file.read_text()
    assert "com.databrickslabs.otel.spark.OtelSparkListener" in config
    assert "com.databrickslabs.otel.spark.OtelQueryExecutionListener" in config
    assert '"spark.otel.auth.token" = "static-token"' in config
    assert '"spark.executorEnv.PYSPARK_OTEL_AUTH_TOKEN" = "static-token"' in config
    assert "DB_OTEL" not in config
