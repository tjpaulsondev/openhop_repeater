"""Device-metrics correctness tests.

Covers the live stats published in MQTT status heartbeats: real errors and
queue_len values (previously hard-coded 0), explicit noise_floor when unknown,
and non-blocking CPU sampling in the hardware stats collector.
"""

import json
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from repeater.data_acquisition import hardware_stats as hw
from repeater.data_acquisition.mqtt_handler import MeshCoreToMqttPusher
from repeater.data_acquisition.storage_collector import StorageCollector


def _make_collector() -> StorageCollector:
    with (
        patch("repeater.data_acquisition.storage_collector.SQLiteHandler"),
        patch("repeater.data_acquisition.storage_collector.RRDToolHandler"),
        patch("repeater.data_acquisition.hardware_stats.HardwareStatsCollector"),
    ):
        collector = StorageCollector(
            config={"storage": {"storage_dir": "/tmp/openhop_repeater_test"}}
        )

    collector._stats_stop_event.set()
    if collector._stats_thread is not None:
        collector._stats_thread.join(timeout=1)
    collector._stats_stop_event = threading.Event()
    collector._stats_thread = None

    collector.sqlite_handler = MagicMock()
    collector.sqlite_handler.get_noise_floor_history.return_value = []
    return collector


def _engine_stub(**overrides) -> SimpleNamespace:
    """Engine (RepeaterHandler) stand-in with the attributes _get_live_stats reads."""
    stub = SimpleNamespace(
        start_time=100.0,
        forwarded_count=5,
        rx_count=9,
        airtime_mgr=SimpleNamespace(get_stats=lambda: {}),
        dispatcher=SimpleNamespace(radio=SimpleNamespace(crc_error_count=7)),
        packet_router=SimpleNamespace(queue=SimpleNamespace(qsize=lambda: 3)),
        get_cached_noise_floor=lambda: -101.5,
    )
    for key, value in overrides.items():
        setattr(stub, key, value)
    return stub


def test_live_stats_reports_real_errors_and_queue_len():
    """errors/queue_len must reflect the radio CRC counter and router queue
    depth, not hard-coded zeros."""
    collector = _make_collector()
    collector.repeater_handler = _engine_stub()

    stats = collector._get_live_stats()

    assert stats["errors"] == 7
    assert stats["queue_len"] == 3


def test_live_stats_noise_floor_prefers_engine_cache():
    """The engine samples noise floor every 30s; live stats should use that
    cache instead of re-querying SQLite on every heartbeat."""
    collector = _make_collector()
    collector.repeater_handler = _engine_stub()

    stats = collector._get_live_stats()

    assert stats["noise_floor"] == -101.5
    collector.sqlite_handler.get_noise_floor_history.assert_not_called()


def test_live_stats_noise_floor_explicit_null_when_unknown():
    """When no measurement exists the key must be present as None, not
    silently omitted, so observers can distinguish unknown from missing."""
    collector = _make_collector()
    collector.repeater_handler = _engine_stub(get_cached_noise_floor=lambda: None)

    stats = collector._get_live_stats()

    assert "noise_floor" in stats
    assert stats["noise_floor"] is None


def test_live_stats_survives_minimal_engine_stub():
    """Engines without dispatcher/router wiring (tests, partial startup) must
    not crash the stats provider."""
    collector = _make_collector()
    collector.repeater_handler = SimpleNamespace(
        start_time=100.0,
        forwarded_count=0,
        rx_count=0,
        airtime_mgr=SimpleNamespace(get_stats=lambda: {}),
    )

    stats = collector._get_live_stats()

    assert stats["errors"] == 0
    assert stats["queue_len"] == 0


class _FakeIdentity:
    def get_public_key(self) -> bytes:
        return bytes.fromhex("AB" * 32)


def _make_pusher_config() -> dict:
    return {
        "repeater": {"node_name": "test-node"},
        "mqtt_brokers": {
            "iata_code": "LAX",
            "status_interval": 0,
            "owner": "",
            "email": "",
            "brokers": [
                {
                    "name": "test-broker",
                    "enabled": True,
                    "host": "broker.example",
                    "port": 1883,
                    "transport": "tcp",
                    "format": "letsmesh",
                    "use_jwt_auth": False,
                    "tls": {"enabled": False, "insecure": False},
                }
            ],
        },
    }


def test_publish_status_does_not_clobber_live_error_and_queue_stats():
    """publish_status previously spread hard-coded errors/queue_len constants
    over the live stats; real provider values must win."""
    pusher = MeshCoreToMqttPusher(
        local_identity=_FakeIdentity(),
        config=_make_pusher_config(),
        stats_provider=lambda: {
            "uptime_secs": 10,
            "packets_sent": 1,
            "packets_received": 2,
            "errors": 7,
            "queue_len": 3,
        },
    )
    conn = pusher.connections[0]
    captured = []
    conn._running = True
    conn.client = MagicMock()
    conn.client.publish = lambda topic, payload, retain=False, qos=0: captured.append(
        {"topic": topic, "payload": payload}
    )

    pusher.publish_status()

    assert len(captured) == 1
    stats = json.loads(captured[0]["payload"])["stats"]
    assert stats["errors"] == 7
    assert stats["queue_len"] == 3


def test_hardware_stats_cpu_sample_is_non_blocking():
    """psutil.cpu_percent(interval=0.1) blocks 100ms per stats call; the
    collector must sample with interval=None (delta since previous call)."""
    fake_psutil = MagicMock()
    fake_psutil.cpu_percent.return_value = 12.5
    fake_psutil.getloadavg.return_value = (0.0, 0.0, 0.0)

    with (
        patch.object(hw, "psutil", fake_psutil),
        patch.object(hw, "PSUTIL_AVAILABLE", True),
    ):
        collector = hw.HardwareStatsCollector()
        collector.get_stats()

    blocking_calls = [
        call
        for call in fake_psutil.cpu_percent.call_args_list
        if call.kwargs.get("interval") not in (None,) or call.args
    ]
    assert not blocking_calls, f"cpu_percent must use interval=None only: {blocking_calls}"
