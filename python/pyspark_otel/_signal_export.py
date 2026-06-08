"""Shared lifecycle helpers for standalone signal export entrypoints."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pyspark_otel._export_common import configure_standalone_export, shutdown_provider
from pyspark_otel._export_plan import SignalName


def cleanup_signal_provider(provider, unbind_provider: Callable[[Any], None], *, keep_provider=None) -> None:
    """Unbind and shut down a provider unless it is the retained provider."""
    if provider is None or provider is keep_provider:
        return
    try:
        unbind_provider(provider)
    finally:
        shutdown_provider(provider)


def replace_signal_provider_locked(
    *,
    current_provider: Callable[[], Any],
    set_provider: Callable[[Any], None],
    provider,
    unbind_provider: Callable[[Any], None],
) -> Any:
    """Publish a provider and clean up the provider it replaced."""
    previous_provider = current_provider()
    set_provider(provider)
    cleanup_signal_provider(previous_provider, unbind_provider, keep_provider=provider)
    return previous_provider


def configure_signal_export_locked(
    *,
    current_provider: Callable[[], Any],
    set_provider: Callable[[Any], None],
    signal: SignalName,
    spark_session,
    config,
    table: str,
    endpoint: str,
    service_name: str,
    create_tables: bool,
    validation_probe: bool,
    raise_on_error: bool,
    provider_factory: Callable[..., Any],
    bind_provider: Callable[[Any], bool],
    unbind_provider: Callable[[Any], None],
    handle_name: str,
    destination: str = "",
    profile: str = "",
    close_callback: Callable[[], None] | None = None,
    on_bound: Callable[[Any, Any, str], Callable[[], None] | None] | None = None,
    resource: Any = None,
    console: bool = False,
):
    """Configure a standalone exporter while replacing any previous provider."""
    handle, provider = configure_standalone_export(
        spark_session,
        signal=signal,
        config=config,
        destination=destination,
        table=table,
        endpoint=endpoint,
        profile=profile,
        service_name=service_name,
        create_tables=create_tables,
        validation_probe=validation_probe,
        raise_on_error=raise_on_error,
        provider_factory=provider_factory,
        bind_provider=bind_provider,
        unbind_provider=unbind_provider,
        handle_name=handle_name,
        close_callback=close_callback,
        on_bound=on_bound,
        resource=resource,
        console=console,
    )
    replace_signal_provider_locked(
        current_provider=current_provider,
        set_provider=set_provider,
        provider=provider,
        unbind_provider=unbind_provider,
    )
    return handle, provider


def unconfigure_signal_export_locked(
    *,
    current_provider: Callable[[], Any],
    set_provider: Callable[[Any], None],
    unbind_provider: Callable[[Any], None],
) -> None:
    """Shut down a standalone exporter provider and clear the module state."""
    provider = current_provider()
    if provider is not None:
        cleanup_signal_provider(provider, unbind_provider)
        set_provider(None)
