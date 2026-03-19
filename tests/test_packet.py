"""
Unit tests for the packet serialization and deserialization module.
"""

import pytest
from core.packet import (
    HEADER_SIZE, MAX_PAYLOAD_SIZE, FileMetadata,
    Packet, PacketFlags, PacketType,
)


class TestPacketSerialization:
    """Tests for Packet serialize/deserialize roundtrip."""

    def test_empty_payload_roundtrip(self):
        """Test serialization of a packet with no payload."""
        pkt = Packet(packet_type=PacketType.SYN, stream_id=0, seq_num=0)
        data = pkt.serialize()
        assert len(data) == HEADER_SIZE

        restored = Packet.deserialize(data)
        assert restored.packet_type == PacketType.SYN
        assert restored.stream_id == 0
        assert restored.seq_num == 0
        assert restored.payload == b""

    def test_data_packet_roundtrip(self):
        """Test serialization of a DATA packet with payload."""
        payload = b"Hello, World! " * 50
        pkt = Packet(
            packet_type=PacketType.DATA,
            stream_id=5,
            seq_num=42,
            ack_num=10,
            flags=PacketFlags.ACK_FLAG | PacketFlags.FINAL_CHUNK,
            window_size=128,
            payload=payload,
        )

        data = pkt.serialize()
        restored = Packet.deserialize(data)

        assert restored.packet_type == PacketType.DATA
        assert restored.stream_id == 5
        assert restored.seq_num == 42
        assert restored.ack_num == 10
        assert restored.flags == PacketFlags.ACK_FLAG | PacketFlags.FINAL_CHUNK
        assert restored.window_size == 128
        assert restored.payload == payload

    def test_max_payload(self):
        """Test with maximum payload size."""
        payload = os.urandom(MAX_PAYLOAD_SIZE)
        pkt = Packet(packet_type=PacketType.DATA, payload=payload)
        data = pkt.serialize()
        restored = Packet.deserialize(data)
        assert restored.payload == payload

    def test_oversized_payload_raises(self):
        """Test that oversized payloads raise ValueError."""
        payload = b"x" * (MAX_PAYLOAD_SIZE + 1)
        pkt = Packet(packet_type=PacketType.DATA, payload=payload)
        with pytest.raises(ValueError, match="exceeds maximum"):
            pkt.serialize()

    def test_truncated_packet_raises(self):
        """Test that truncated data raises ValueError."""
        with pytest.raises(ValueError, match="too short"):
            Packet.deserialize(b"\x00" * 10)

    def test_bad_magic_raises(self):
        """Test that wrong magic number raises ValueError."""
        pkt = Packet(packet_type=PacketType.SYN)
        data = bytearray(pkt.serialize())
        data[0] = 0xFF  # Corrupt magic
        with pytest.raises(ValueError, match="Invalid magic"):
            Packet.deserialize(bytes(data))

    def test_checksum_corruption_detected(self):
        """Test that corrupted data is detected via checksum."""
        pkt = Packet(packet_type=PacketType.DATA, payload=b"important data")
        data = bytearray(pkt.serialize())
        # Corrupt a byte in the payload
        data[-1] ^= 0xFF
        with pytest.raises(ValueError, match="Checksum mismatch"):
            Packet.deserialize(bytes(data))

    def test_all_packet_types(self):
        """Test roundtrip for every packet type."""
        for ptype in PacketType:
            pkt = Packet(packet_type=ptype, seq_num=100)
            data = pkt.serialize()
            restored = Packet.deserialize(data)
            assert restored.packet_type == ptype

    def test_flags(self):
        """Test that boolean flag properties work correctly."""
        pkt = Packet(
            packet_type=PacketType.DATA,
            flags=PacketFlags.ACK_FLAG | PacketFlags.RETRANSMIT | PacketFlags.FINAL_CHUNK,
        )
        assert pkt.is_ack
        assert pkt.is_retransmit
        assert pkt.is_final

    def test_repr(self):
        """Test string representation."""
        pkt = Packet(
            packet_type=PacketType.DATA,
            stream_id=1,
            seq_num=5,
            flags=PacketFlags.ACK_FLAG,
            payload=b"hi",
        )
        s = repr(pkt)
        assert "DATA" in s
        assert "seq=5" in s
        assert "ACK_FLAG" in s


class TestFileMetadata:
    """Tests for FileMetadata serialization."""

    def test_roundtrip(self):
        """Test FileMetadata serialize/deserialize."""
        meta = FileMetadata(
            filename="test.bin",
            file_size=1024 * 1024,
            chunk_size=65536,
            total_chunks=16,
            sha256_hash="abc123def456",
            transfer_id="test-001",
        )
        data = meta.serialize()
        restored = FileMetadata.deserialize(data)

        assert restored.filename == "test.bin"
        assert restored.file_size == 1024 * 1024
        assert restored.chunk_size == 65536
        assert restored.total_chunks == 16
        assert restored.sha256_hash == "abc123def456"
        assert restored.transfer_id == "test-001"


import os
