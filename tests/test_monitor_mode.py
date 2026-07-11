"""Issues #347/#348: monitor ("listen / no-repeat") mode must stay silent.

A repeater in monitor mode still answered discovery requests (#347) and
participated in tracepath (#348) because those responses are injected as
local transmissions, which only the no_tx mode gates. Login/admin and
authenticated REQs stay available so the node can still be managed and
re-enabled remotely.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from repeater.handler_helpers.discovery import DiscoveryHelper
from repeater.handler_helpers.trace import TraceHelper


def _discovery_helper(mode: str) -> DiscoveryHelper:
    helper = DiscoveryHelper(
        local_identity=SimpleNamespace(get_public_key=lambda: b"\xab" * 32),
        packet_injector=AsyncMock(),
        response_jitter_ms=0,
        mode_getter=lambda: mode,
    )
    helper._send_discovery_response = MagicMock()
    return helper


_DISCOVERY_REQUEST = {"tag": 1, "filter": 0x04, "prefix_only": False, "snr": 0.0, "rssi": -90}


def test_discovery_response_suppressed_in_monitor_mode():
    helper = _discovery_helper("monitor")

    helper._on_discovery_request(dict(_DISCOVERY_REQUEST))

    helper._send_discovery_response.assert_not_called()


def test_discovery_response_sent_in_forward_mode():
    helper = _discovery_helper("forward")

    helper._on_discovery_request(dict(_DISCOVERY_REQUEST))

    helper._send_discovery_response.assert_called_once()


def _trace_helper(mode: str) -> TraceHelper:
    repeater_handler = SimpleNamespace(
        config={"repeater": {"mode": mode}},
        is_duplicate=lambda _pkt: False,
    )
    return TraceHelper(
        local_hash=0xAB,
        repeater_handler=repeater_handler,
        local_identity=SimpleNamespace(get_public_key=lambda: b"\xab" + b"x" * 31),
    )


def test_trace_not_forwarded_in_monitor_mode():
    helper = _trace_helper("monitor")
    packet = SimpleNamespace(path=bytearray())

    assert helper._should_forward_trace(packet, b"\xab", flags=0, hash_width=1) is False


def test_trace_forwarded_in_forward_mode():
    helper = _trace_helper("forward")
    packet = SimpleNamespace(path=bytearray())

    assert helper._should_forward_trace(packet, b"\xab", flags=0, hash_width=1) is True


def test_discovery_unknown_mode_falls_back_to_responding():
    """A typo'd/unknown mode must be treated as forward (matching the engine),
    not silently silence discovery."""
    helper = _discovery_helper("Forward")  # wrong case = unknown

    helper._on_discovery_request(dict(_DISCOVERY_REQUEST))

    helper._send_discovery_response.assert_called_once()


def test_trace_unknown_mode_falls_back_to_forwarding():
    helper = _trace_helper("bogus")
    packet = SimpleNamespace(path=bytearray())

    assert helper._should_forward_trace(packet, b"\xab", flags=0, hash_width=1) is True


def test_trace_null_repeater_config_does_not_crash():
    """A null `repeater:` section in YAML must not raise inside the gate."""
    repeater_handler = SimpleNamespace(config={"repeater": None}, is_duplicate=lambda _p: False)
    helper = TraceHelper(
        local_hash=0xAB,
        repeater_handler=repeater_handler,
        local_identity=SimpleNamespace(get_public_key=lambda: b"\xab" + b"x" * 31),
    )
    packet = SimpleNamespace(path=bytearray())

    assert helper._should_forward_trace(packet, b"\xab", flags=0, hash_width=1) is True
