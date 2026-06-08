"""Tests for pyspark_otel.logging_config."""

import logging

from pyspark_otel.logging_config import configure_logging


class TestConfigureLogging:
    def test_sets_debug_level(self):
        configure_logging("DEBUG")
        assert logging.getLogger("pyspark.otel").level == logging.DEBUG

    def test_sets_info_level(self):
        configure_logging("INFO")
        assert logging.getLogger("pyspark.otel").level == logging.INFO

    def test_sets_warning_level(self):
        configure_logging("WARNING")
        assert logging.getLogger("pyspark.otel").level == logging.WARNING

    def test_sets_error_level(self):
        configure_logging("ERROR")
        assert logging.getLogger("pyspark.otel").level == logging.ERROR

    def test_case_insensitive(self):
        configure_logging("debug")
        assert logging.getLogger("pyspark.otel").level == logging.DEBUG
        configure_logging("Info")
        assert logging.getLogger("pyspark.otel").level == logging.INFO

    def test_invalid_level_falls_back_to_warning(self):
        configure_logging("BOGUS")
        assert logging.getLogger("pyspark.otel").level == logging.WARNING

    def test_reads_env_var(self, monkeypatch):
        monkeypatch.setenv("PYSPARK_OTEL_LOG_LEVEL", "ERROR")
        configure_logging()
        assert logging.getLogger("pyspark.otel").level == logging.ERROR

    def test_defaults_to_warning_when_no_env(self, monkeypatch):
        monkeypatch.delenv("PYSPARK_OTEL_LOG_LEVEL", raising=False)
        configure_logging()
        assert logging.getLogger("pyspark.otel").level == logging.WARNING

    def test_child_loggers_inherit_level(self):
        configure_logging("DEBUG")
        child = logging.getLogger("pyspark.otel.connect")
        assert child.getEffectiveLevel() == logging.DEBUG
