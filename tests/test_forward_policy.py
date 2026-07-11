"""Issue #353: 1-byte dest-hash collisions must not swallow flood packets.

A TXT_MSG whose first byte happens to match a local identity is consumed
unconditionally, even when decryption fails - i.e. the packet was really
addressed to another node that shares our hash byte (1-in-256 with 1-byte
hashes) and should have been repeated. When the core handler cannot decrypt
the message, the helper must NOT consume the packet so the engine can flood
it onward to the real destination.

Tests use the real openhop_core Packet (which defines __slots__) so a fix
that relies on a non-slot attribute cannot pass here unnoticed.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest
from openhop_core.protocol import Packet
from openhop_core.protocol.constants import PH_TYPE_SHIFT, ROUTE_TYPE_FLOOD

from repeater.handler_helpers.text import TextHelper

_PAYLOAD_TYPE_TXT = 0x02


def _txt_flood_packet(dest_hash: int, src_hash: int = 0x66) -> Packet:
    pkt = Packet()
    pkt.header = ROUTE_TYPE_FLOOD | (_PAYLOAD_TYPE_TXT << PH_TYPE_SHIFT)
    pkt.payload = bytearray([dest_hash, src_hash, 0xAA, 0xBB])
    pkt.payload_len = len(pkt.payload)
    return pkt


@pytest.mark.asyncio
async def test_text_collision_with_failed_decrypt_is_forwarded():
    helper = TextHelper(identity_manager=MagicMock(), acl_dict={})

    async def _handler_decrypt_fails(pkt):
        return None  # core handler leaves packet.decrypted falsy on failure

    helper.handlers[0x10] = {
        "handler": _handler_decrypt_fails,
        "name": "id-a",
        "type": "repeater",
    }
    pkt = _txt_flood_packet(dest_hash=0x10)

    handled = await helper.process_text_packet(pkt)

    assert handled is False, "undecryptable collision packet must be forwarded"
    assert not pkt.is_marked_do_not_retransmit()


@pytest.mark.asyncio
async def test_text_packet_with_successful_decrypt_is_consumed():
    helper = TextHelper(identity_manager=MagicMock(), acl_dict={})
    helper._on_message_received = AsyncMock()

    async def _handler_decrypts(pkt):
        pkt.decrypted = {"text": "hello"}  # real Packet slot, set on success

    helper.handlers[0x10] = {"handler": _handler_decrypts, "name": "id-a", "type": "repeater"}
    pkt = _txt_flood_packet(dest_hash=0x10)

    handled = await helper.process_text_packet(pkt)

    assert handled is True
    assert pkt.is_marked_do_not_retransmit()
    helper._on_message_received.assert_awaited_once()
