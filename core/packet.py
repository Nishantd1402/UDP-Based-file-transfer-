"""
Packet format definition and serialization for the UDP file transfer protocol.

Binary packet format (Big-Endian):
┌───────────────────────────────────────────────────────────┐
│  Magic (2B) │ Version (1B) │ Type (1B) │ Flags (1B)      │
│  Stream ID (2B) │ Sequence # (4B) │ Ack # (4B)           │
│  Window Size (2B) │ Payload Length (2B) │ Checksum (4B)   │
│  Payload (variable, up to 1400 bytes)                     │
└───────────────────────────────────────────────────────────┘
Total header: 23 bytes
"""

import struct
import zlib
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Optional


# Protocol constants
MAGIC = 0x46_54  # "FT" for File Transfer
VERSION = 1
MAX_PAYLOAD_SIZE = 1400  # Stay under typical MTU of 1500
HEADER_FORMAT = "!HBBBHIIHHI"  # Big-endian: 2+1+1+1+2+4+4+2+2+4 = 23 bytes
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 23


class PacketType(IntEnum):
    """Protocol packet types."""
    SYN = 0x01
    SYN_ACK = 0x02
    ACK = 0x03
    DATA = 0x04
    FIN = 0x05
    FILE_META = 0x06
    HASH_VERIFY = 0x07
    NACK = 0x08
    HEARTBEAT = 0x09
    RST = 0x0A  # Connection reset


class PacketFlags(IntEnum):
    """Bit flags for packet options."""
    NONE = 0x00
    ACK_FLAG = 0x01
    RETRANSMIT = 0x02
    ENCRYPTED = 0x04
    FINAL_CHUNK = 0x08
    SELECTIVE_ACK = 0x10


@dataclass
class Packet:
    """
    Represents a single protocol packet with header fields and payload.
    
    All numeric fields are unsigned. The checksum covers the entire packet
    (header + payload) with the checksum field zeroed during computation.
    """
    packet_type: PacketType
    stream_id: int = 0
    seq_num: int = 0
    ack_num: int = 0
    flags: int = PacketFlags.NONE
    window_size: int = 64
    payload: bytes = b""

    def serialize(self) -> bytes:
        """Serialize packet to bytes for transmission."""
        payload_length = len(self.payload)
        if payload_length > MAX_PAYLOAD_SIZE:
            raise ValueError(
                f"Payload size {payload_length} exceeds maximum {MAX_PAYLOAD_SIZE}"
            )

        # Pack header with checksum = 0 for computation
        header = struct.pack(
            HEADER_FORMAT,
            MAGIC,
            VERSION,
            int(self.packet_type),
            self.flags,
            self.stream_id,
            self.seq_num,
            self.ack_num,
            self.window_size,
            payload_length,
            0,  # Checksum placeholder
        )

        # Compute CRC32 over header (with zero checksum) + payload
        checksum = zlib.crc32(header + self.payload) & 0xFFFFFFFF

        # Re-pack header with actual checksum
        header = struct.pack(
            HEADER_FORMAT,
            MAGIC,
            VERSION,
            int(self.packet_type),
            self.flags,
            self.stream_id,
            self.seq_num,
            self.ack_num,
            self.window_size,
            payload_length,
            checksum,
        )

        return header + self.payload

    @classmethod
    def deserialize(cls, data: bytes) -> "Packet":
        """Deserialize bytes into a Packet. Raises ValueError on corruption."""
        if len(data) < HEADER_SIZE:
            raise ValueError(
                f"Packet too short: {len(data)} bytes, need at least {HEADER_SIZE}"
            )

        # Unpack header
        (
            magic, version, ptype, flags, stream_id,
            seq_num, ack_num, window_size, payload_length, checksum
        ) = struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])

        # Validate magic number
        if magic != MAGIC:
            raise ValueError(f"Invalid magic number: 0x{magic:04X}")

        # Validate version
        if version != VERSION:
            raise ValueError(f"Unsupported protocol version: {version}")

        # Validate payload length
        expected_total = HEADER_SIZE + payload_length
        if len(data) < expected_total:
            raise ValueError(
                f"Packet truncated: have {len(data)}, expected {expected_total}"
            )

        payload = data[HEADER_SIZE:expected_total]

        # Verify checksum: re-create header with checksum zeroed
        header_for_check = struct.pack(
            HEADER_FORMAT,
            magic, version, ptype, flags, stream_id,
            seq_num, ack_num, window_size, payload_length,
            0,  # Zero checksum for verification
        )
        expected_checksum = zlib.crc32(header_for_check + payload) & 0xFFFFFFFF
        if checksum != expected_checksum:
            raise ValueError(
                f"Checksum mismatch: got 0x{checksum:08X}, "
                f"expected 0x{expected_checksum:08X}"
            )

        return cls(
            packet_type=PacketType(ptype),
            stream_id=stream_id,
            seq_num=seq_num,
            ack_num=ack_num,
            flags=flags,
            window_size=window_size,
            payload=payload,
        )

    @property
    def is_ack(self) -> bool:
        return bool(self.flags & PacketFlags.ACK_FLAG)

    @property
    def is_retransmit(self) -> bool:
        return bool(self.flags & PacketFlags.RETRANSMIT)

    @property
    def is_final(self) -> bool:
        return bool(self.flags & PacketFlags.FINAL_CHUNK)

    def __repr__(self) -> str:
        flag_names = []
        for f in PacketFlags:
            if f != PacketFlags.NONE and (self.flags & f):
                flag_names.append(f.name)
        flags_str = "|".join(flag_names) if flag_names else "NONE"
        return (
            f"Packet(type={self.packet_type.name}, stream={self.stream_id}, "
            f"seq={self.seq_num}, ack={self.ack_num}, flags={flags_str}, "
            f"win={self.window_size}, payload={len(self.payload)}B)"
        )


@dataclass
class FileMetadata:
    """Metadata sent at the start of a file transfer."""
    filename: str
    file_size: int
    chunk_size: int
    total_chunks: int
    sha256_hash: str
    transfer_id: str

    def serialize(self) -> bytes:
        """Serialize file metadata to bytes for the FILE_META payload."""
        import json
        data = {
            "filename": self.filename,
            "file_size": self.file_size,
            "chunk_size": self.chunk_size,
            "total_chunks": self.total_chunks,
            "sha256_hash": self.sha256_hash,
            "transfer_id": self.transfer_id,
        }
        return json.dumps(data).encode("utf-8")

    @classmethod
    def deserialize(cls, data: bytes) -> "FileMetadata":
        """Deserialize file metadata from bytes."""
        import json
        d = json.loads(data.decode("utf-8"))
        return cls(
            filename=d["filename"],
            file_size=d["file_size"],
            chunk_size=d["chunk_size"],
            total_chunks=d["total_chunks"],
            sha256_hash=d["sha256_hash"],
            transfer_id=d["transfer_id"],
        )
