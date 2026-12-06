"""Client-bound tracing entry points on a closed client fail with CANCELLED (SPEC 2.4).

``init_tracing`` / ``init_telemetry`` do no request of their own, so the transport cannot reject
them; the client checks itself and never hands out a handle nobody shuts down.
Never ``ConfigError``.
"""

from __future__ import annotations

import pytest

import grow_opentelemetry_collector as sdk
from _support import make_config


def test_init_tracing_is_shut_down_by_close() -> None:
    c = sdk.OtelCollectorClient(make_config("http://127.0.0.1:9"))
    handle = c.init_tracing(set_global=False)
    assert not handle.is_shut_down
    c.close()
    assert handle.is_shut_down


def test_init_tracing_on_closed_client_is_cancelled() -> None:
    c = sdk.OtelCollectorClient(make_config("http://127.0.0.1:9"))
    c.close()
    with pytest.raises(sdk.CancelledError, match="client is closed") as info:
        c.init_tracing(set_global=False)
    assert info.value.code == sdk.ErrorCode.CANCELLED


async def test_async_init_tracing_on_closed_client_is_cancelled() -> None:
    c = sdk.AsyncOtelCollectorClient(make_config("http://127.0.0.1:9"))
    await c.aclose()
    with pytest.raises(sdk.CancelledError, match="client is closed") as info:
        c.init_tracing(set_global=False)
    assert info.value.code == sdk.ErrorCode.CANCELLED
