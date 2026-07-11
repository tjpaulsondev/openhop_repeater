"""Radio shutdown/quiesce behavior.

The SX1262 must be brought to a known idle state early in shutdown and its
cleanup must be bounded, so a slow or stuck radio can never cause systemd to
SIGKILL the process mid-cleanup (which leaves the chip in RX-continuous state
that the next start cannot reset - "can't set to standby").
"""

import threading
import time
from types import SimpleNamespace

import pytest

from repeater.main import RepeaterDaemon


def _base_config():
    return {
        "repeater": {"node_name": "n1", "mode": "forward"},
        "logging": {"level": "INFO"},
        "http": {"host": "127.0.0.1", "port": 8123},
    }


def _make_daemon(radio) -> RepeaterDaemon:
    daemon = RepeaterDaemon(_base_config(), radio=radio)
    # Neutralize the other teardown steps so tests isolate radio handling.
    daemon.companion_frame_servers = []
    daemon.companion_bridges = {}
    daemon.router = None
    daemon.http_server = None
    daemon.glass_handler = None
    daemon.sensor_manager = None
    daemon.gps_service = None
    daemon.repeater_handler = None
    return daemon


@pytest.mark.asyncio
async def test_shutdown_quiesces_radio_before_cleanup():
    """The radio must be put to sleep (quiesced) before cleanup() runs."""
    order = []
    radio = SimpleNamespace(
        sleep=lambda: order.append("sleep"),
        cleanup=lambda: order.append("cleanup"),
    )
    daemon = _make_daemon(radio)

    await daemon._shutdown()

    assert order == ["sleep", "cleanup"], f"expected quiesce before cleanup, got {order}"


@pytest.mark.asyncio
async def test_shutdown_is_bounded_when_radio_cleanup_blocks(monkeypatch):
    """A radio whose cleanup() blocks must not hang shutdown past the bound."""
    monkeypatch.setattr(RepeaterDaemon, "RADIO_CLEANUP_TIMEOUT", 0.2)
    monkeypatch.setattr(RepeaterDaemon, "RADIO_QUIESCE_TIMEOUT", 0.2)
    release = threading.Event()

    radio = SimpleNamespace(sleep=lambda: None, cleanup=lambda: release.wait(30))
    daemon = _make_daemon(radio)

    start = time.monotonic()
    try:
        await daemon._shutdown()
        elapsed = time.monotonic() - start
        assert elapsed < 3.0, f"shutdown hung on blocking cleanup ({elapsed:.1f}s)"
    finally:
        release.set()


@pytest.mark.asyncio
async def test_shutdown_is_bounded_when_radio_quiesce_blocks(monkeypatch):
    """A radio whose sleep() blocks must not hang the quiesce step."""
    monkeypatch.setattr(RepeaterDaemon, "RADIO_QUIESCE_TIMEOUT", 0.2)
    monkeypatch.setattr(RepeaterDaemon, "RADIO_CLEANUP_TIMEOUT", 0.2)
    release = threading.Event()

    radio = SimpleNamespace(sleep=lambda: release.wait(30), cleanup=lambda: None)
    daemon = _make_daemon(radio)

    start = time.monotonic()
    try:
        await daemon._shutdown()
        elapsed = time.monotonic() - start
        assert elapsed < 3.0, f"quiesce hung on blocking sleep ({elapsed:.1f}s)"
    finally:
        release.set()


@pytest.mark.asyncio
async def test_shutdown_cleans_up_even_if_quiesce_raises():
    """A quiesce failure must not prevent the final radio cleanup."""
    cleaned = []

    def _boom():
        raise RuntimeError("SPI error")

    radio = SimpleNamespace(sleep=_boom, cleanup=lambda: cleaned.append(True))
    daemon = _make_daemon(radio)

    await daemon._shutdown()

    assert cleaned == [True], "cleanup must still run after a quiesce error"


@pytest.mark.asyncio
async def test_shutdown_tolerates_radio_without_sleep_or_cleanup():
    """A radio object lacking sleep()/cleanup() must not crash shutdown."""
    daemon = _make_daemon(radio=object())

    await daemon._shutdown()  # must not raise
