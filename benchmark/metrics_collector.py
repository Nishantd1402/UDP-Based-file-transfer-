"""
Real-time performance metrics collector.

Collects and logs system and transfer metrics at configurable intervals:
- Throughput (MB/s, Mbps)
- RTT statistics
- Packet loss rate
- Retransmission count
- CPU usage
- Memory usage
- Transfer completion time
"""

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import psutil

from core.logger import ProtocolLogger, setup_logger
from core.transport_interface import TransferMetrics


@dataclass
class MetricSample:
    """A single point-in-time metric sample."""
    timestamp: float
    elapsed_s: float
    cpu_percent: float
    memory_mb: float
    throughput_mb_s: float = 0.0
    bytes_transferred: int = 0
    packets_in_flight: int = 0
    cwnd: int = 0
    rtt_ms: float = 0.0
    retransmissions: int = 0


class MetricsCollector:
    """
    Collects performance metrics periodically during file transfers.
    
    Runs as a background asyncio task, sampling system resources and
    transport-level metrics at the configured interval.
    """

    def __init__(
        self,
        sample_interval: float = 1.0,
        logger: Optional[ProtocolLogger] = None,
    ):
        self.sample_interval = sample_interval
        self.samples: List[MetricSample] = []
        self._start_time: float = 0.0
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._log = logger or ProtocolLogger(setup_logger("metrics"))
        self._process = psutil.Process()

        # Externally updated values
        self._bytes_transferred: int = 0
        self._packets_in_flight: int = 0
        self._cwnd: int = 0
        self._rtt_ms: float = 0.0
        self._retransmissions: int = 0

    def update(
        self,
        bytes_transferred: int = 0,
        packets_in_flight: int = 0,
        cwnd: int = 0,
        rtt_ms: float = 0.0,
        retransmissions: int = 0,
    ):
        """Update transport-level metrics (called by the transport layer)."""
        self._bytes_transferred = bytes_transferred
        self._packets_in_flight = packets_in_flight
        self._cwnd = cwnd
        self._rtt_ms = rtt_ms
        self._retransmissions = retransmissions

    async def start(self):
        """Start the background metric collection loop."""
        self._start_time = time.monotonic()
        self._running = True
        self._task = asyncio.create_task(self._collection_loop())
        self._log.metric("Metrics collection started")

    async def stop(self) -> List[MetricSample]:
        """Stop collection and return all samples."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._log.metric(f"Metrics collection stopped, {len(self.samples)} samples collected")
        return self.samples

    async def _collection_loop(self):
        """Background loop that samples metrics periodically."""
        prev_bytes = 0
        prev_time = self._start_time

        while self._running:
            try:
                await asyncio.sleep(self.sample_interval)

                now = time.monotonic()
                elapsed = now - self._start_time
                dt = now - prev_time

                # System metrics
                cpu_percent = self._process.cpu_percent()
                mem_info = self._process.memory_info()
                memory_mb = mem_info.rss / (1024 * 1024)

                # Throughput
                bytes_delta = self._bytes_transferred - prev_bytes
                throughput_mb_s = (bytes_delta / (1024 * 1024)) / dt if dt > 0 else 0.0

                sample = MetricSample(
                    timestamp=now,
                    elapsed_s=round(elapsed, 3),
                    cpu_percent=round(cpu_percent, 1),
                    memory_mb=round(memory_mb, 1),
                    throughput_mb_s=round(throughput_mb_s, 2),
                    bytes_transferred=self._bytes_transferred,
                    packets_in_flight=self._packets_in_flight,
                    cwnd=self._cwnd,
                    rtt_ms=round(self._rtt_ms, 2),
                    retransmissions=self._retransmissions,
                )
                self.samples.append(sample)

                self._log.metric(
                    f"Sample: throughput={throughput_mb_s:.2f} MB/s, "
                    f"CPU={cpu_percent:.1f}%, MEM={memory_mb:.1f}MB, "
                    f"RTT={self._rtt_ms:.1f}ms, cwnd={self._cwnd}",
                )

                prev_bytes = self._bytes_transferred
                prev_time = now

            except asyncio.CancelledError:
                break
            except Exception as e:
                self._log.error(f"Metrics collection error: {e}")

    def get_summary(self) -> dict:
        """Generate a summary of all collected samples."""
        if not self.samples:
            return {}

        cpu_values = [s.cpu_percent for s in self.samples]
        mem_values = [s.memory_mb for s in self.samples]
        throughput_values = [s.throughput_mb_s for s in self.samples if s.throughput_mb_s > 0]

        return {
            "total_samples": len(self.samples),
            "duration_s": round(self.samples[-1].elapsed_s, 3),
            "cpu": {
                "avg": round(sum(cpu_values) / len(cpu_values), 1),
                "max": round(max(cpu_values), 1),
                "min": round(min(cpu_values), 1),
            },
            "memory_mb": {
                "avg": round(sum(mem_values) / len(mem_values), 1),
                "max": round(max(mem_values), 1),
                "min": round(min(mem_values), 1),
            },
            "throughput_mb_s": {
                "avg": round(sum(throughput_values) / len(throughput_values), 2) if throughput_values else 0,
                "max": round(max(throughput_values), 2) if throughput_values else 0,
                "min": round(min(throughput_values), 2) if throughput_values else 0,
            },
        }

    def export_json(self, filepath: str):
        """Export all samples to a JSON file."""
        data = {
            "summary": self.get_summary(),
            "samples": [
                {
                    "elapsed_s": s.elapsed_s,
                    "cpu_percent": s.cpu_percent,
                    "memory_mb": s.memory_mb,
                    "throughput_mb_s": s.throughput_mb_s,
                    "bytes_transferred": s.bytes_transferred,
                    "packets_in_flight": s.packets_in_flight,
                    "cwnd": s.cwnd,
                    "rtt_ms": s.rtt_ms,
                    "retransmissions": s.retransmissions,
                }
                for s in self.samples
            ],
        }
        with open(filepath, "w") as f:
            json.dump(data, f, indent=2)
