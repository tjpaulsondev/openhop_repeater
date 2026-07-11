"""Shared UTC timestamp helpers.

All wall-clock strings leaving the daemon (web API, MQTT, telemetry export)
must be tz-aware UTC. Naive local-time strings get mislabeled as UTC by
downstream consumers (issue #338).
"""

from datetime import datetime, timezone


def utc_now_iso() -> str:
    """Current time as a tz-aware UTC ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()


def epoch_to_utc_iso(epoch: float) -> str:
    """Unix epoch seconds as a tz-aware UTC ISO-8601 string."""
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()
