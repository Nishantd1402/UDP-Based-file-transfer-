"""
WebRTC transport using aiortc DataChannel for P2P file transfer.

Features:
- DataChannel-based transport (UDP under the hood, with SCTP reliability)
- WebSocket-based signaling for SDP/ICE exchange
- STUN server support for NAT traversal
- Binary data transfer (no base64 overhead) with JSON control messages
- Flow control via bufferedAmount backpressure
"""

import asyncio
import hashlib
import json
import os
import struct
import time
from typing import Optional

from core.logger import ProtocolLogger, setup_logger
from core.packet import FileMetadata
from core.transport_interface import TransferMetrics, TransportInterface, TransportMode


# WebRTC data chunks — keep under SCTP message size limits
# Each binary DC message: [4B chunk_index][2B sub_index][raw data]
BINARY_HEADER_SIZE = 6            # 4-byte chunk index + 2-byte sub-chunk index
DC_MAX_PAYLOAD = 15000            # Safe payload per DC message (<16KB SCTP limit)
CHUNK_SIZE = 64 * 1024            # 64KB logical file chunks
SIGNALING_TIMEOUT = 30.0          # Timeout for signaling
CONNECTION_TIMEOUT = 30.0         # Timeout for WebRTC connection
BUFFER_HIGH_WATER = 1024 * 1024   # 1MB — pause sending when bufferedAmount exceeds this
BUFFER_LOW_WATER = 256 * 1024     # 256KB — resume when below this


class WebRTCTransport(TransportInterface):
    """
    WebRTC-based P2P file transfer using DataChannel.

    Uses aiortc for the WebRTC stack and a WebSocket signaling server
    for SDP offer/answer and ICE candidate exchange.

    Data protocol over DataChannel:
      - Control messages: JSON text  {"type": "meta"|"fin"|"hash_verify", ...}
      - Data messages: binary bytes  [4B chunk_idx BE][2B sub_idx BE][raw sub-chunk data]
    """

    def __init__(self, signaling_url: str = "", debug: bool = False):
        super().__init__(TransportMode.WEBRTC)
        self._debug = debug
        self._base_logger = setup_logger("webrtc_transport", debug_mode=debug)
        self._log = ProtocolLogger(self._base_logger, transport="webrtc")
        self._signaling_url = signaling_url or "ws://localhost:8765"

        # These will be set after aiortc import
        self._pc = None       # RTCPeerConnection
        self._dc = None       # DataChannel
        self._ws = None       # WebSocket to signaling server (aiohttp session)
        self._session = None  # aiohttp ClientSession

        # Receive buffer
        self._receive_queue: asyncio.Queue = asyncio.Queue()
        self._dc_open = asyncio.Event()
        self._dc_closed = asyncio.Event()

        # STUN servers for NAT traversal
        self._stun_servers = [
            "stun:stun.l.google.com:19302",
            "stun:stun1.l.google.com:19302",
        ]

    def _check_aiortc(self):
        """Verify aiortc is available."""
        try:
            import aiortc  # noqa
            return True
        except ImportError:
            self._log.error(
                "aiortc not installed. Install with: pip install aiortc"
            )
            return False

    def _make_room_name(self, host: str, port: int) -> str:
        """Create a normalized room name from host:port.

        Uses only the port to avoid mismatch between 0.0.0.0 and 127.0.0.1.
        """
        return f"file-transfer-{port}"

    async def _connect_signaling(self, room: str):
        """Connect to the WebSocket signaling server using aiohttp client."""
        import aiohttp
        self._session = aiohttp.ClientSession()
        url = f"{self._signaling_url}?room={room}"
        self._ws = await self._session.ws_connect(url, timeout=SIGNALING_TIMEOUT)
        self._log.handshake(f"Connected to signaling server, room={room}")

    async def _send_signaling(self, msg_type: str, data: dict):
        """Send a message to the signaling server."""
        await self._ws.send_json({"type": msg_type, "data": data})

    async def _recv_signaling(self, timeout: float = SIGNALING_TIMEOUT) -> dict:
        """Receive a message from the signaling server."""
        import aiohttp
        msg = await asyncio.wait_for(self._ws.receive(), timeout=timeout)
        if msg.type == aiohttp.WSMsgType.TEXT:
            return json.loads(msg.data)
        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
            raise ConnectionError(f"Signaling connection closed: {msg.type}")
        return json.loads(msg.data)

    def _setup_pc(self):
        """Create RTCPeerConnection with STUN config."""
        from aiortc import RTCPeerConnection, RTCConfiguration, RTCIceServer

        config = RTCConfiguration(
            iceServers=[RTCIceServer(urls=self._stun_servers)]
        )
        self._pc = RTCPeerConnection(configuration=config)

        @self._pc.on("connectionstatechange")
        async def on_state_change():
            self._log.handshake(f"Connection state: {self._pc.connectionState}")
            if self._pc.connectionState == "failed":
                self._dc_closed.set()

    def _setup_dc_handlers(self, dc):
        """Setup DataChannel event handlers.

        Handles the race condition where the DC may already be open
        by the time on_datachannel fires on the receiver side.
        """
        self._dc = dc

        @dc.on("open")
        def on_open():
            self._log.handshake("DataChannel opened")
            self._dc_open.set()

        # Race condition fix: if DC is already open (receiver side),
        # the "open" event won't fire again, so check immediately.
        if hasattr(dc, 'readyState') and dc.readyState == "open":
            self._log.handshake("DataChannel already open")
            self._dc_open.set()

        @dc.on("message")
        def on_message(message):
            # message can be str (JSON control) or bytes (binary data)
            try:
                self._receive_queue.put_nowait(message)
            except asyncio.QueueFull:
                pass

        @dc.on("close")
        def on_close():
            self._log.handshake("DataChannel closed")
            self._dc_closed.set()

    # ─── Connection ─────────────────────────────────────────────

    async def connect(self, host: str, port: int) -> None:
        """
        Sender: create offer and exchange via signaling.
        host:port are used to construct the signaling room name.
        """
        if not self._check_aiortc():
            raise RuntimeError("aiortc not available")

        from aiortc import RTCSessionDescription

        room = self._make_room_name(host, port)
        await self._connect_signaling(room)

        self._setup_pc()

        # Create DataChannel (ordered + reliable by default via SCTP)
        dc = self._pc.createDataChannel("file-transfer", ordered=True)
        self._setup_dc_handlers(dc)

        # Create and send offer
        offer = await self._pc.createOffer()
        await self._pc.setLocalDescription(offer)

        await self._send_signaling("offer", {
            "sdp": self._pc.localDescription.sdp,
            "type": self._pc.localDescription.type,
        })
        self._log.handshake("Offer sent, waiting for answer...")

        # Wait for answer from signaling (consume messages until we get an answer)
        answer_received = False
        while not answer_received:
            msg = await self._recv_signaling()
            if msg["type"] == "answer":
                answer = RTCSessionDescription(
                    sdp=msg["data"]["sdp"],
                    type=msg["data"]["type"],
                )
                await self._pc.setRemoteDescription(answer)
                self._log.handshake("Answer received, waiting for DataChannel to open...")
                answer_received = True
            elif msg["type"] == "candidate":
                # aiortc handles ICE candidates internally via SDP
                pass

        # Wait for DataChannel to open (ICE negotiation happens in background)
        await asyncio.wait_for(self._dc_open.wait(), timeout=CONNECTION_TIMEOUT)
        self._connected = True
        self._log.handshake("WebRTC connection established (sender)")

    async def listen(self, host: str, port: int) -> None:
        """
        Receiver: wait for offer and send answer via signaling.
        """
        if not self._check_aiortc():
            raise RuntimeError("aiortc not available")

        from aiortc import RTCSessionDescription

        room = self._make_room_name(host, port)
        await self._connect_signaling(room)

        self._setup_pc()

        # Handle incoming DataChannel
        @self._pc.on("datachannel")
        def on_datachannel(dc):
            self._log.handshake(f"Incoming DataChannel: {dc.label}")
            self._setup_dc_handlers(dc)

        # Wait for offer
        self._log.handshake("Waiting for offer...")
        while True:
            msg = await self._recv_signaling()
            if msg["type"] == "offer":
                offer = RTCSessionDescription(
                    sdp=msg["data"]["sdp"],
                    type=msg["data"]["type"],
                )
                await self._pc.setRemoteDescription(offer)

                # Create and send answer
                answer = await self._pc.createAnswer()
                await self._pc.setLocalDescription(answer)
                await self._send_signaling("answer", {
                    "sdp": self._pc.localDescription.sdp,
                    "type": self._pc.localDescription.type,
                })
                self._log.handshake("Answer sent")
                break

        # Wait for DataChannel to open
        await asyncio.wait_for(self._dc_open.wait(), timeout=CONNECTION_TIMEOUT)
        self._connected = True
        self._log.handshake("WebRTC connection established (receiver)")

    # ─── Helper: send/receive over DataChannel ──────────────────

    async def _dc_send_json(self, obj: dict):
        """Send a JSON control message as text over the DataChannel."""
        self._dc.send(json.dumps(obj))
        await asyncio.sleep(0)

    async def _dc_send_chunk(self, chunk_idx: int, data: bytes):
        """Send a file chunk as one or more binary DC messages.

        Each message: [4B chunk_idx][2B sub_idx][raw sub-chunk data]
        The receiver accumulates sub-chunks by chunk_idx.
        """
        sub_idx = 0
        offset = 0
        while offset < len(data):
            # Check backpressure
            if hasattr(self._dc, 'bufferedAmount') and self._dc.bufferedAmount > BUFFER_HIGH_WATER:
                while self._dc.bufferedAmount > BUFFER_LOW_WATER:
                    await asyncio.sleep(0.01)

            payload = data[offset:offset + DC_MAX_PAYLOAD]
            # Pack header: 4-byte chunk_idx + 2-byte sub_idx (big-endian)
            header = struct.pack("!IH", chunk_idx, sub_idx)
            self._dc.send(header + payload)
            offset += len(payload)
            sub_idx += 1
            await asyncio.sleep(0)

    async def _dc_recv(self, timeout: float = 60.0):
        """Receive data from the DataChannel (str or bytes)."""
        return await asyncio.wait_for(self._receive_queue.get(), timeout=timeout)

    async def _dc_recv_json(self, timeout: float = 60.0) -> dict:
        """Receive a JSON control message from the DataChannel."""
        data = await self._dc_recv(timeout)
        if isinstance(data, bytes):
            return json.loads(data.decode("utf-8"))
        return json.loads(data)

    # ─── File Transfer ──────────────────────────────────────────

    async def send_file(self, filepath: str) -> TransferMetrics:
        """Send a file over WebRTC DataChannel.

        Protocol:
          1. Send JSON metadata: {"type": "meta", "data": {...}}
          2. For each chunk: send binary frame [4B index | raw data]
          3. Send JSON fin: {"type": "fin"}
          4. Wait for JSON hash_verify from receiver
        """
        if not self._connected:
            raise RuntimeError("Not connected")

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
            transfer_id="webrtc",
        )

        self.metrics = TransferMetrics(transport_mode="webrtc", file_size=file_size)
        self.metrics.start_time = time.monotonic()

        # 1. Send metadata as JSON
        meta_dict = json.loads(file_meta.serialize().decode())
        await self._dc_send_json({"type": "meta", "data": meta_dict})
        self._log.handshake(f"Sent metadata: {file_meta.filename} ({file_size} bytes)")

        # 2. Send data chunks as binary sub-messages
        bytes_sent = 0
        with open(filepath, "rb") as f:
            chunk_idx = 0
            while True:
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    break

                # Send chunk as one or more self-contained binary DC messages
                await self._dc_send_chunk(chunk_idx, chunk)

                bytes_sent += len(chunk)
                chunk_idx += 1
                self._report_progress(bytes_sent, file_size)

                # Yield to event loop periodically
                if chunk_idx % 10 == 0:
                    await asyncio.sleep(0.001)

        # 3. Send FIN
        await self._dc_send_json({"type": "fin"})

        # 4. Wait for hash verification
        try:
            result = await self._dc_recv_json(timeout=30.0)
            if result.get("type") == "hash_verify":
                if result.get("match"):
                    self._log.handshake("Hash verified by receiver ✓")
                else:
                    self._log.error("Hash mismatch!")
        except asyncio.TimeoutError:
            self._log.error("Timeout waiting for hash verification")

        self.metrics.end_time = time.monotonic()
        self.metrics.packets_sent = total_chunks
        self.metrics.finalize()

        self._log.metric("Transfer metrics", detail=json.dumps(self.metrics.to_dict()))
        return self.metrics

    async def receive_file(self, output_dir: str) -> TransferMetrics:
        """Receive a file over WebRTC DataChannel.

        Protocol:
          1. Receive JSON metadata
          2. Receive binary frames [4B chunk_idx][2B sub_idx][raw data] until JSON fin
          3. Reassemble file in chunk order
          4. Send JSON hash_verify result
        """
        if not self._connected:
            raise RuntimeError("Not connected")

        output_dir = os.path.abspath(output_dir)
        os.makedirs(output_dir, exist_ok=True)

        # 1. Receive metadata
        msg = await self._dc_recv_json(timeout=60.0)
        if msg.get("type") != "meta":
            raise RuntimeError(f"Expected meta, got {msg.get('type')}")

        file_meta = FileMetadata.deserialize(json.dumps(msg["data"]).encode())
        self._log.handshake(f"Receiving: {file_meta.filename} ({file_meta.file_size} bytes)")

        self.metrics = TransferMetrics(transport_mode="webrtc", file_size=file_meta.file_size)
        self.metrics.start_time = time.monotonic()

        output_path = os.path.join(output_dir, file_meta.filename)

        # 2. Receive data chunks
        # chunks[chunk_idx] = {sub_idx: bytes, ...}
        chunks = {}
        bytes_received = 0

        while True:
            raw = await self._dc_recv(timeout=120.0)

            if isinstance(raw, str):
                # JSON control message
                ctrl = json.loads(raw)
                if ctrl.get("type") == "fin":
                    break
                # ignore other control messages during data phase
                continue

            # Binary data frame: [4B chunk_idx][2B sub_idx][raw sub-chunk data]
            if len(raw) >= BINARY_HEADER_SIZE:
                chunk_idx, sub_idx = struct.unpack("!IH", raw[:BINARY_HEADER_SIZE])
                sub_data = raw[BINARY_HEADER_SIZE:]

                if chunk_idx not in chunks:
                    chunks[chunk_idx] = {}
                chunks[chunk_idx][sub_idx] = sub_data

                bytes_received += len(sub_data)
                self._report_progress(min(bytes_received, file_meta.file_size), file_meta.file_size)
            else:
                self._log.error(f"Received unexpectedly small binary message ({len(raw)} bytes)")

        # 3. Write to file (in chunk order, sub-chunks in order)
        with open(output_path, "wb") as f:
            for chunk_idx in sorted(chunks.keys()):
                sub_chunks = chunks[chunk_idx]
                for sub_idx in sorted(sub_chunks.keys()):
                    f.write(sub_chunks[sub_idx])

        # 4. Verify hash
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
            self._log.handshake(f"SHA256 verified: {computed_hash[:16]}...")
        else:
            self._log.error(
                f"SHA256 MISMATCH! Expected: {file_meta.sha256_hash}, "
                f"Got: {computed_hash}"
            )

        # Send verification to sender
        await self._dc_send_json({
            "type": "hash_verify",
            "match": hash_match,
            "hash": computed_hash,
        })

        self.metrics.end_time = time.monotonic()
        self.metrics.packets_received = len(chunks)
        self.metrics.finalize()

        self._log.metric("Receive metrics", detail=json.dumps(self.metrics.to_dict()))
        return self.metrics

    async def close(self) -> None:
        """Close the WebRTC connection."""
        self._connected = False
        if self._pc:
            await self._pc.close()
        if self._ws:
            await self._ws.close()
        if self._session:
            await self._session.close()
        self._log.handshake("WebRTC connection closed")
