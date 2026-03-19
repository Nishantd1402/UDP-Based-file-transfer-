"""
Stream multiplexer for managing multiple logical streams over a single UDP connection.

Each stream has its own:
- ReliabilityLayer (independent ACK tracking, retransmissions)
- Send/receive buffers
- Stream ID

This provides QUIC-like per-stream head-of-line blocking isolation.
"""

import asyncio
from dataclasses import dataclass, field
from typing import Callable, Coroutine, Dict, List, Optional, Tuple

from core.congestion_control import CongestionController
from core.logger import ProtocolLogger, setup_logger
from core.packet import Packet, PacketType
from core.reliability_layer import ReliabilityLayer


@dataclass
class Stream:
    """A single logical stream within a multiplexed connection."""
    stream_id: int
    reliability: ReliabilityLayer
    send_buffer: asyncio.Queue = field(default_factory=lambda: asyncio.Queue())
    receive_buffer: asyncio.Queue = field(default_factory=lambda: asyncio.Queue())
    is_open: bool = True
    bytes_sent: int = 0
    bytes_received: int = 0


class StreamManager:
    """
    Manages multiple logical streams over a single transport connection.
    
    All streams share one congestion controller (connection-level congestion
    control, as in QUIC) but have independent reliability layers (per-stream
    loss recovery to avoid head-of-line blocking across streams).
    """

    def __init__(
        self,
        congestion_controller: Optional[CongestionController] = None,
        logger: Optional[ProtocolLogger] = None,
    ):
        self.streams: Dict[int, Stream] = {}
        self.congestion = congestion_controller or CongestionController()
        self._next_stream_id: int = 0
        self._log = logger or ProtocolLogger(setup_logger("stream_manager"))

    def create_stream(self, stream_id: Optional[int] = None) -> Stream:
        """Create and register a new logical stream."""
        if stream_id is None:
            stream_id = self._next_stream_id
            self._next_stream_id += 1

        if stream_id in self.streams:
            return self.streams[stream_id]

        reliability = ReliabilityLayer(
            window_size=self.congestion.window_size,
            logger=self._log,
        )

        stream = Stream(stream_id=stream_id, reliability=reliability)
        self.streams[stream_id] = stream

        self._log.stream(
            f"Created stream {stream_id}",
            stream_id=stream_id,
        )
        return stream

    def get_stream(self, stream_id: int) -> Optional[Stream]:
        """Get an existing stream by ID."""
        return self.streams.get(stream_id)

    def get_or_create_stream(self, stream_id: int) -> Stream:
        """Get an existing stream or create a new one."""
        if stream_id not in self.streams:
            return self.create_stream(stream_id)
        return self.streams[stream_id]

    def close_stream(self, stream_id: int):
        """Close and remove a stream."""
        if stream_id in self.streams:
            self.streams[stream_id].is_open = False
            self._log.stream(f"Closed stream {stream_id}", stream_id=stream_id)

    def prepare_send(self, stream_id: int, packet: Packet) -> Optional[Packet]:
        """
        Prepare a packet for sending on a specific stream.
        Assigns sequence number via the stream's reliability layer.
        Returns None if the congestion window is full.
        """
        stream = self.get_or_create_stream(stream_id)

        # Check congestion window (shared across all streams)
        total_in_flight = sum(
            s.reliability.bytes_in_flight for s in self.streams.values()
        )
        max_bytes_in_flight = self.congestion.window_size * 1400  # packets * payload_size

        if total_in_flight >= max_bytes_in_flight and packet.packet_type == PacketType.DATA:
            return None  # Window full, caller should wait

        packet.stream_id = stream_id
        packet = stream.reliability.prepare_send(packet)
        stream.bytes_sent += len(packet.payload)

        # Sync window size from congestion controller
        stream.reliability.set_window_size(self.congestion.window_size)

        return packet

    def process_ack(self, stream_id: int, ack_num: int) -> Optional[float]:
        """
        Process an ACK for a specific stream.
        Updates congestion controller and returns RTT sample if available.
        """
        stream = self.get_stream(stream_id)
        if stream is None:
            return None

        rtt_sample = stream.reliability.process_ack(ack_num)

        # Update congestion controller (shared)
        self.congestion.on_ack(ack_num)

        # Sync updated window size to all streams
        new_window = self.congestion.window_size
        for s in self.streams.values():
            s.reliability.set_window_size(new_window)

        return rtt_sample

    def process_received(self, stream_id: int, packet: Packet) -> List[Packet]:
        """
        Process a received data packet on a specific stream.
        Returns in-order packets ready for delivery.
        """
        stream = self.get_or_create_stream(stream_id)
        delivered = stream.reliability.process_received(packet)
        for pkt in delivered:
            stream.bytes_received += len(pkt.payload)
        return delivered

    def get_retransmit_packets(self) -> List[Packet]:
        """Get all packets needing retransmission across all streams."""
        all_retransmits = []
        for stream in self.streams.values():
            if not stream.is_open:
                continue
            retransmits = stream.reliability.get_retransmit_packets()
            if retransmits:
                self.congestion.on_timeout()
                # Sync updated window size
                new_window = self.congestion.window_size
                for s in self.streams.values():
                    s.reliability.set_window_size(new_window)
            all_retransmits.extend(retransmits)
        return all_retransmits

    def get_stats(self) -> dict:
        """Aggregate stats from all streams and congestion controller."""
        stream_stats = {}
        for sid, stream in self.streams.items():
            stream_stats[sid] = {
                "bytes_sent": stream.bytes_sent,
                "bytes_received": stream.bytes_received,
                "is_open": stream.is_open,
                "reliability": stream.reliability.get_stats(),
            }

        return {
            "num_streams": len(self.streams),
            "congestion": self.congestion.get_stats(),
            "streams": stream_stats,
        }
