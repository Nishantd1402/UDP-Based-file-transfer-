"""
TCP transport for baseline file transfer.

Uses native TCP reliability — no custom congestion control or reliability layer.
This transport exists purely for benchmark comparison against the custom UDP mode.
Uses asyncio streams with a simple length-prefixed framing protocol.
"""

import asyncio
import hashlib
import json
import os
import time
from typing import Optional, Tuple

from core.logger import ProtocolLogger, setup_logger
from core.packet import FileMetadata
from core.transport_interface import TransferMetrics, TransportInterface, TransportMode


CHUNK_SIZE = 64 * 1024  # 64KB chunks
FRAME_HEADER_SIZE = 8   # 4 bytes type + 4 bytes length


class FrameType:
    """Simple frame type identifiers for TCP framing."""
    FILE_META = 1
    DATA = 2
    FIN = 3
    HASH_VERIFY = 4


class TCPTransport(TransportInterface):
    """
    TCP-based file transfer using native TCP reliability.
    
    Framing protocol:
        [Type: 4 bytes][Length: 4 bytes][Payload: Length bytes]
    """

    def __init__(self, debug: bool = False):
        super().__init__(TransportMode.TCP)
        self._debug = debug
        self._base_logger = setup_logger("tcp_transport", debug_mode=debug)
        self._log = ProtocolLogger(self._base_logger, transport="tcp")

        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._server: Optional[asyncio.Server] = None

        # Client connection event (for server mode)
        self._client_connected = asyncio.Event()

    async def _send_frame(self, frame_type: int, payload: bytes):
        """Send a length-prefixed frame."""
        import struct
        header = struct.pack("!II", frame_type, len(payload))
        self._writer.write(header + payload)
        await self._writer.drain()

    async def _recv_frame(self) -> Tuple[int, bytes]:
        """Receive a length-prefixed frame."""
        import struct
        header = await self._reader.readexactly(FRAME_HEADER_SIZE)
        frame_type, length = struct.unpack("!II", header)
        payload = await self._reader.readexactly(length) if length > 0 else b""
        return frame_type, payload

    # ─── Connection ─────────────────────────────────────────────

    async def connect(self, host: str, port: int) -> None:
        """Connect to a TCP receiver."""
        self._log.handshake(f"Connecting to {host}:{port}")
        self._reader, self._writer = await asyncio.open_connection(host, port)
        self._connected = True
        self._log.handshake("TCP connection established (sender)")

    async def listen(self, host: str, port: int) -> None:
        """Listen for incoming TCP connection."""
        self._log.handshake(f"Listening on {host}:{port}")

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            self._reader = reader
            self._writer = writer
            self._client_connected.set()

        self._server = await asyncio.start_server(handle_client, host, port)
        self._log.handshake("Waiting for connection...")
        await self._client_connected.wait()
        self._connected = True
        self._log.handshake("TCP connection established (receiver)")

    # ─── File Transfer ──────────────────────────────────────────

    async def send_file(self, filepath: str) -> TransferMetrics:
        """Send a file over TCP."""
        if not self._connected:
            raise RuntimeError("Not connected. Call connect() first.")

        filepath = os.path.abspath(filepath)
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"File not found: {filepath}")

        file_size = os.path.getsize(filepath)
        total_chunks = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE

        # Compute SHA256
        sha256 = hashlib.sha256()
        with open(filepath, "rb") as f:
            while True:
                block = f.read(8192)
                if not block:
                    break
                sha256.update(block)

        file_meta = FileMetadata(
            filename=os.path.basename(filepath),
            file_size=file_size,
            chunk_size=CHUNK_SIZE,
            total_chunks=total_chunks,
            sha256_hash=sha256.hexdigest(),
            transfer_id="tcp",
        )

        self.metrics = TransferMetrics(transport_mode="tcp", file_size=file_size)
        self.metrics.start_time = time.monotonic()

        self._log.data(f"Sending: {filepath} ({file_size} bytes)")

        # Send metadata
        await self._send_frame(FrameType.FILE_META, file_meta.serialize())

        # Send data chunks
        bytes_sent = 0
        with open(filepath, "rb") as f:
            while True:
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    break
                await self._send_frame(FrameType.DATA, chunk)
                bytes_sent += len(chunk)
                self._report_progress(bytes_sent, file_size)

        # Send FIN
        await self._send_frame(FrameType.FIN, b"")

        # Wait for hash verification
        try:
            frame_type, payload = await asyncio.wait_for(self._recv_frame(), timeout=30.0)
            if frame_type == FrameType.HASH_VERIFY:
                result = json.loads(payload.decode("utf-8"))
                if result.get("match"):
                    self._log.data("Hash verified by receiver")
                else:
                    self._log.error("Hash mismatch reported by receiver!")
        except asyncio.TimeoutError:
            self._log.error("Timeout waiting for hash verification")

        self.metrics.end_time = time.monotonic()
        self.metrics.packets_sent = total_chunks
        self.metrics.finalize()

        self._log.metric("Transfer metrics", detail=json.dumps(self.metrics.to_dict()))
        return self.metrics

    async def receive_file(self, output_dir: str) -> TransferMetrics:
        """Receive a file over TCP."""
        if not self._connected:
            raise RuntimeError("Not connected. Call listen() first.")

        output_dir = os.path.abspath(output_dir)
        os.makedirs(output_dir, exist_ok=True)

        # Receive metadata
        frame_type, payload = await self._recv_frame()
        if frame_type != FrameType.FILE_META:
            raise RuntimeError(f"Expected FILE_META, got frame type {frame_type}")

        file_meta = FileMetadata.deserialize(payload)
        self._log.data(f"Receiving: {file_meta.filename} ({file_meta.file_size} bytes)")

        self.metrics = TransferMetrics(transport_mode="tcp", file_size=file_meta.file_size)
        self.metrics.start_time = time.monotonic()

        output_path = os.path.join(output_dir, file_meta.filename)

        # Receive data chunks
        bytes_received = 0
        with open(output_path, "wb") as f:
            while True:
                frame_type, data = await self._recv_frame()
                if frame_type == FrameType.FIN:
                    break
                if frame_type == FrameType.DATA:
                    f.write(data)
                    bytes_received += len(data)
                    self._report_progress(bytes_received, file_meta.file_size)

        # Verify hash
        sha256 = hashlib.sha256()
        with open(output_path, "rb") as f:
            while True:
                block = f.read(8192)
                if not block:
                    break
                sha256.update(block)

        computed_hash = sha256.hexdigest()
        hash_match = computed_hash == file_meta.sha256_hash

        if hash_match:
            self._log.data(f"SHA256 verified: {computed_hash}")
        else:
            self._log.error(
                f"SHA256 MISMATCH! Expected: {file_meta.sha256_hash}, "
                f"Got: {computed_hash}"
            )

        # Send verification result
        await self._send_frame(
            FrameType.HASH_VERIFY,
            json.dumps({"match": hash_match, "hash": computed_hash}).encode("utf-8"),
        )

        self.metrics.end_time = time.monotonic()
        self.metrics.packets_received = file_meta.total_chunks
        self.metrics.finalize()

        self._log.metric("Receive metrics", detail=json.dumps(self.metrics.to_dict()))
        return self.metrics

    # ─── Close ──────────────────────────────────────────────────

    async def close(self) -> None:
        """Close the TCP connection."""
        self._connected = False
        if self._writer:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        self._log.handshake("TCP connection closed")
