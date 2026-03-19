"""
End-to-end integration tests for file transfer.
Tests UDP, TCP, and WebRTC file transfers over localhost.
"""

import asyncio
import hashlib
import os
import tempfile
import pytest
import pytest_asyncio

from core.tcp_transport import TCPTransport
from core.udp_transport import UDPTransport


def create_test_file(size_bytes: int = 1024 * 100) -> str:
    """Create a temporary test file with random data."""
    fd, path = tempfile.mkstemp(suffix=".bin", prefix="test_transfer_")
    with os.fdopen(fd, "wb") as f:
        # Write in chunks to avoid memory issues with large files
        remaining = size_bytes
        while remaining > 0:
            chunk = min(remaining, 8192)
            f.write(os.urandom(chunk))
            remaining -= chunk
    return path


def file_sha256(filepath: str) -> str:
    """Compute SHA256 of a file."""
    sha = hashlib.sha256()
    with open(filepath, "rb") as f:
        while True:
            block = f.read(8192)
            if not block:
                break
            sha.update(block)
    return sha.hexdigest()


class TestTCPTransfer:
    """Integration tests for TCP file transfer."""

    @pytest.mark.asyncio
    async def test_small_file_transfer(self):
        """Transfer a small file over TCP and verify integrity."""
        test_file = create_test_file(size_bytes=50_000)  # 50 KB
        output_dir = tempfile.mkdtemp(prefix="tcp_recv_")

        try:
            sender = TCPTransport()
            receiver = TCPTransport()
            port = 19001

            async def do_receive():
                await receiver.listen("127.0.0.1", port)
                return await receiver.receive_file(output_dir)

            async def do_send():
                await asyncio.sleep(0.3)
                await sender.connect("127.0.0.1", port)
                return await sender.send_file(test_file)

            recv_task = asyncio.create_task(do_receive())
            send_task = asyncio.create_task(do_send())

            send_metrics = await send_task
            recv_metrics = await recv_task

            await sender.close()
            await receiver.close()

            # Verify file integrity
            original_hash = file_sha256(test_file)
            received_file = os.path.join(output_dir, os.path.basename(test_file))
            received_hash = file_sha256(received_file)

            assert original_hash == received_hash, "SHA256 mismatch!"
            assert send_metrics.throughput_mb_s > 0
            assert send_metrics.transfer_duration > 0

        finally:
            os.unlink(test_file)
            # Cleanup output
            for f in os.listdir(output_dir):
                os.unlink(os.path.join(output_dir, f))
            os.rmdir(output_dir)

    @pytest.mark.asyncio
    async def test_medium_file_transfer(self):
        """Transfer a 1 MB file over TCP."""
        test_file = create_test_file(size_bytes=1_000_000)  # 1 MB
        output_dir = tempfile.mkdtemp(prefix="tcp_recv_")

        try:
            sender = TCPTransport()
            receiver = TCPTransport()
            port = 19002

            async def do_receive():
                await receiver.listen("127.0.0.1", port)
                return await receiver.receive_file(output_dir)

            async def do_send():
                await asyncio.sleep(0.3)
                await sender.connect("127.0.0.1", port)
                return await sender.send_file(test_file)

            recv_task = asyncio.create_task(do_receive())
            send_task = asyncio.create_task(do_send())

            await send_task
            await recv_task

            await sender.close()
            await receiver.close()

            # Verify
            original_hash = file_sha256(test_file)
            received_file = os.path.join(output_dir, os.path.basename(test_file))
            received_hash = file_sha256(received_file)
            assert original_hash == received_hash

        finally:
            os.unlink(test_file)
            for f in os.listdir(output_dir):
                os.unlink(os.path.join(output_dir, f))
            os.rmdir(output_dir)


class TestUDPTransfer:
    """Integration tests for UDP file transfer."""

    @pytest.mark.asyncio
    async def test_small_file_transfer(self):
        """Transfer a small file over UDP and verify integrity."""
        test_file = create_test_file(size_bytes=50_000)  # 50 KB
        output_dir = tempfile.mkdtemp(prefix="udp_recv_")

        try:
            sender = UDPTransport()
            receiver = UDPTransport()
            port = 19010

            async def do_receive():
                await receiver.listen("127.0.0.1", port)
                return await receiver.receive_file(output_dir)

            async def do_send():
                await asyncio.sleep(0.5)
                await sender.connect("127.0.0.1", port)
                return await sender.send_file(test_file)

            recv_task = asyncio.create_task(do_receive())
            send_task = asyncio.create_task(do_send())

            send_metrics = await asyncio.wait_for(send_task, timeout=60.0)
            recv_metrics = await asyncio.wait_for(recv_task, timeout=60.0)

            await sender.close()
            await receiver.close()

            # Verify file integrity
            original_hash = file_sha256(test_file)
            received_file = os.path.join(output_dir, os.path.basename(test_file))
            received_hash = file_sha256(received_file)

            assert original_hash == received_hash, "SHA256 mismatch!"
            assert send_metrics.transfer_duration > 0

        finally:
            os.unlink(test_file)
            for f in os.listdir(output_dir):
                os.unlink(os.path.join(output_dir, f))
            os.rmdir(output_dir)


class TestWebRTCTransfer:
    """Integration tests for WebRTC file transfer."""

    @pytest.mark.asyncio
    async def test_small_file_transfer(self):
        """Transfer a small file over WebRTC and verify integrity."""
        from signaling.signaling_server import SignalingServer
        from core.webrtc_transport import WebRTCTransport

        test_file = create_test_file(size_bytes=50_000)  # 50 KB
        output_dir = tempfile.mkdtemp(prefix="webrtc_recv_")

        # Start embedded signaling server
        signaling_port = 19099
        signaling_server = SignalingServer(host="127.0.0.1", port=signaling_port)
        runner = await signaling_server.start()

        signaling_url = f"http://127.0.0.1:{signaling_port}"
        webrtc_port = 19020  # Used only for room naming

        try:
            sender = WebRTCTransport(signaling_url=signaling_url)
            receiver = WebRTCTransport(signaling_url=signaling_url)

            async def do_receive():
                await receiver.listen("127.0.0.1", webrtc_port)
                return await receiver.receive_file(output_dir)

            async def do_send():
                await asyncio.sleep(1.0)  # Let receiver connect to signaling first
                await sender.connect("127.0.0.1", webrtc_port)
                return await sender.send_file(test_file)

            recv_task = asyncio.create_task(do_receive())
            send_task = asyncio.create_task(do_send())

            send_metrics = await asyncio.wait_for(send_task, timeout=60.0)
            recv_metrics = await asyncio.wait_for(recv_task, timeout=60.0)

            await sender.close()
            await receiver.close()

            # Verify file integrity
            original_hash = file_sha256(test_file)
            received_file = os.path.join(output_dir, os.path.basename(test_file))
            received_hash = file_sha256(received_file)

            assert original_hash == received_hash, "SHA256 mismatch!"
            assert send_metrics.throughput_mb_s > 0
            assert send_metrics.transfer_duration > 0

        finally:
            await runner.cleanup()
            os.unlink(test_file)
            for f in os.listdir(output_dir):
                os.unlink(os.path.join(output_dir, f))
            os.rmdir(output_dir)
