"""Running cumulative packet counters.

get_cumulative_counts() used to run two full-table scans over the packets
table on every recorded packet (behind a 3s TTL cache). The counters are now
seeded from SQL once and incremented in memory per stored packet: O(1) per
packet, always fresh, and re-seeded after retention cleanup.
"""

import time

from repeater.data_acquisition.sqlite_handler import SQLiteHandler


def _packet(**overrides) -> dict:
    record = {"timestamp": time.time(), "type": 4, "transmitted": True}
    record.update(overrides)
    return record


def test_counts_update_immediately_without_table_rescan(tmp_path):
    """After seeding, each stored packet must be reflected immediately in the
    counts without re-running the aggregate scans (no TTL staleness window)."""
    handler = SQLiteHandler(tmp_path)
    handler.store_packet(_packet(type=4, transmitted=True))
    first = handler.get_cumulative_counts()
    assert first["rx_total"] == 1

    statements = []
    conn = handler._connect()
    conn.set_trace_callback(statements.append)
    try:
        handler.store_packet(_packet(type=1, transmitted=False))
        second = handler.get_cumulative_counts()
    finally:
        conn.set_trace_callback(None)

    assert second["rx_total"] == 2, "counts must be fresh immediately after a store"
    assert second["tx_total"] == 1
    assert second["drop_total"] == 1
    assert second["type_counts"]["type_4"] == 1
    assert second["type_counts"]["type_1"] == 1

    scans = [s for s in statements if "GROUP BY type" in s or "rx_total" in s]
    assert not scans, f"per-packet path must not rescan the packets table: {scans}"


def test_counts_bucket_high_types_as_other(tmp_path):
    handler = SQLiteHandler(tmp_path)
    handler.get_cumulative_counts()  # seed on empty table
    handler.store_packet(_packet(type=42, transmitted=True))

    counts = handler.get_cumulative_counts()

    assert counts["type_counts"]["type_other"] == 1


def test_counts_match_sql_after_reopen(tmp_path):
    """A fresh handler (daemon restart) must seed identical counts from SQL."""
    handler = SQLiteHandler(tmp_path)
    handler.store_packet(_packet(type=4, transmitted=True))
    handler.store_packet(_packet(type=1, transmitted=False))
    handler.store_packet(_packet(type=15, transmitted=True))
    before = handler.get_cumulative_counts()

    reopened = SQLiteHandler(tmp_path)
    after = reopened.get_cumulative_counts()

    assert after == before


def test_counts_reseed_after_retention_cleanup(tmp_path):
    """Counts mirror the rows currently in the DB, so retention cleanup must
    be reflected on the next read instead of serving stale totals."""
    handler = SQLiteHandler(tmp_path)
    handler.store_packet(_packet(timestamp=time.time() - 10 * 86400))
    assert handler.get_cumulative_counts()["rx_total"] == 1

    handler.cleanup_old_data(days=7)

    assert handler.get_cumulative_counts()["rx_total"] == 0


def test_counts_reseed_after_packet_table_purge(tmp_path):
    """/api/db_purge empties the packets table via purge_table; the running
    counters must reset instead of serving stale totals until restart."""
    handler = SQLiteHandler(tmp_path)
    handler.store_packet(_packet())
    assert handler.get_cumulative_counts()["rx_total"] == 1

    handler.purge_table("packets")

    assert handler.get_cumulative_counts()["rx_total"] == 0
