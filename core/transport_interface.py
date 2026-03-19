"""
Abstract transport interface that all transport modes (UDP, TCP, WebRTC) implement.
Provides a common API for file sending/receiving with metrics collection.
"""

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Coroutine, Optional
import time


class TransportMode(str, Enum):
    """Available transport protocols."""
    UDP = "udp"
    TCP = "tcp"
    WEBRTC = "webrtc"


@dataclass
class TransferMetrics:
    """Collected performance metrics for a file transfer."""
    transport_mode: str = ""
    file_size: int = 0

    # Timing
    start_time: float = 0.0
    end_time: float = 0.0
    transfer_duration: float = 0.0

    # Throughput
    throughput_mbps: float = 0.0      # Megabits per second
    throughput_mb_s: float = 0.0      # Megabytes per second

    # Network
    avg_rtt_ms: float = 0.0
    min_rtt_ms: float = float("inf")
    max_rtt_ms: float = 0.0

    # Reliability (UDP only)
    packets_sent: int = 0
    packets_received: int = 0
    packets_lost: int = 0
    packet_loss_rate: float = 0.0
    retransmissions: int = 0

    # System resources
    avg_cpu_percent: float = 0.0
    avg_memory_mb: float = 0.0
    peak_memory_mb: float = 0.0

    def finalize(self):
        """Compute derived metrics after transfer completes."""
        if self.end_time > self.start_time:
            self.transfer_duration = self.end_time - self.start_time
        if self.transfer_duration > 0:
            bytes_transferred = self.file_size
            self.throughput_mb_s = bytes_transferred / (1024 * 1024) / self.transfer_duration
            self.throughput_mbps = self.throughput_mb_s * 8
        if self.packets_sent > 0:
            self.packet_loss_rate = self.packets_lost / self.packets_sent

    def to_dict(self) -> dict:
        """Convert metrics to a dictionary for logging/serialization."""
        return {
            "transport_mode": self.transport_mode,
            "file_size_bytes": self.file_size,
            "transfer_duration_s": round(self.transfer_duration, 3),
            "throughput_mbps": round(self.throughput_mbps, 2),
            "throughput_mb_s": round(self.throughput_mb_s, 2),
            "avg_rtt_ms": round(self.avg_rtt_ms, 2),
            "min_rtt_ms": round(self.min_rtt_ms, 2) if self.min_rtt_ms != float("inf") else 0.0,
            "max_rtt_ms": round(self.max_rtt_ms, 2),
            "packets_sent": self.packets_sent,
            "packets_received": self.packets_received,
            "packets_lost": self.packets_lost,
            "packet_loss_rate": round(self.packet_loss_rate, 4),
            "retransmissions": self.retransmissions,
            "avg_cpu_percent": round(self.avg_cpu_percent, 1),
            "avg_memory_mb": round(self.avg_memory_mb, 1),
            "peak_memory_mb": round(self.peak_memory_mb, 1),
        }


class TransportInterface(ABC):
    """
    Abstract base class for all transport implementations.
    
    Each transport mode (UDP, TCP, WebRTC) must implement these methods
    to provide a uniform API for file transfer operations.
    """

    def __init__(self, mode: TransportMode):
        self.mode = mode
        self.metrics = TransferMetrics(transport_mode=mode.value)
        self._connected = False
        self._progress_callback: Optional[Callable[[int, int], None]] = None

    @property
    def connected(self) -> bool:
        return self._connected

    def set_progress_callback(self, callback: Callable[[int, int], None]):
        """Set callback for transfer progress updates: callback(bytes_done, total_bytes)."""
        self._progress_callback = callback

    def _report_progress(self, bytes_done: int, total_bytes: int):
        """Invoke progress callback if set."""
        if self._progress_callback:
            self._progress_callback(bytes_done, total_bytes)

    @abstractmethod
    async def connect(self, host: str, port: int) -> None:
        """Establish connection to peer (sender calls this)."""
        ...

    @abstractmethod
    async def listen(self, host: str, port: int) -> None:
        """Start listening for incoming connections (receiver calls this)."""
        ...

    @abstractmethod
    async def send_file(self, filepath: str) -> TransferMetrics:
        """
        Send a file to the connected peer.
        Returns metrics collected during the transfer.
        """
        ...

    @abstractmethod
    async def receive_file(self, output_dir: str) -> TransferMetrics:
        """
        Receive a file from the connected peer.
        Returns metrics collected during the transfer.
        """
        ...

    @abstractmethod
    async def close(self) -> None:
        """Close the connection and release resources."""
        ...

    def get_metrics(self) -> TransferMetrics:
        """Return the current transfer metrics."""
        return self.metrics
