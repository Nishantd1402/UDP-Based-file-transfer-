"""
Reliability layer implementing QUIC-like reliable delivery over UDP.

Features:
- Selective ACK tracking
- Retransmission with exponential backoff
- RTT estimation (Jacobson/Karels algorithm)
- Sliding window flow control
- Timeout management
"""

import asyncio
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from core.logger import ProtocolLogger, setup_logger
from core.packet import Packet, PacketFlags, PacketType


@dataclass
class RTTEstimator:
    """
    RTT estimation using the Jacobson/Karels algorithm.
    
    SRTT = (1 - α) * SRTT + α * RTT_sample     (α = 1/8)
    RTTVAR = (1 - β) * RTTVAR + β * |SRTT - RTT_sample|  (β = 1/4)
    RTO = SRTT + max(G, 4 * RTTVAR)             (G = clock granularity)
    """
    srtt: float = 0.0          # Smoothed RTT (seconds)
    rttvar: float = 0.0        # RTT variance (seconds)
    rto: float = 1.0           # Retransmission timeout (seconds)
    min_rto: float = 0.2       # Minimum RTO (200ms)
    max_rto: float = 60.0      # Maximum RTO (60s)
    has_sample: bool = False    # Whether we've seen any RTT samples

    # Collect stats
    samples: int = 0
    total_rtt: float = 0.0
    min_rtt: float = float("inf")
    max_rtt: float = 0.0

    def update(self, rtt_sample: float):
        """Update RTT estimates with a new measurement."""
        self.samples += 1
        self.total_rtt += rtt_sample
        self.min_rtt = min(self.min_rtt, rtt_sample)
        self.max_rtt = max(self.max_rtt, rtt_sample)

        if not self.has_sample:
            # First sample — initialize
            self.srtt = rtt_sample
            self.rttvar = rtt_sample / 2
            self.has_sample = True
        else:
            # Jacobson/Karels
            alpha = 0.125   # 1/8
            beta = 0.25     # 1/4
            self.rttvar = (1 - beta) * self.rttvar + beta * abs(self.srtt - rtt_sample)
            self.srtt = (1 - alpha) * self.srtt + alpha * rtt_sample

        # Compute RTO
        clock_granularity = 0.01  # 10ms
        self.rto = self.srtt + max(clock_granularity, 4 * self.rttvar)
        self.rto = max(self.min_rto, min(self.rto, self.max_rto))

    @property
    def avg_rtt(self) -> float:
        return self.total_rtt / self.samples if self.samples > 0 else 0.0


@dataclass
class SentPacketInfo:
    """Tracking information for a sent packet awaiting acknowledgement."""
    packet: Packet
    send_time: float
    retransmit_count: int = 0
    next_retransmit_time: float = 0.0
    acked: bool = False


class ReliabilityLayer:
    """
    Manages reliable delivery over unreliable UDP transport.
    
    - Tracks sent packets and awaits ACKs
    - Implements sliding window flow control
    - Retransmits on timeout with exponential backoff
    - Supports selective ACK to reduce spurious retransmissions
    """

    MAX_RETRANSMITS = 10

    def __init__(self, window_size: int = 64, logger: Optional[ProtocolLogger] = None):
        # Send-side state
        self.next_seq_num: int = 0
        self.send_window: OrderedDict[int, SentPacketInfo] = OrderedDict()
        self.send_window_size: int = window_size

        # Receive-side state
        self.expected_seq_num: int = 0
        self.receive_buffer: Dict[int, Packet] = {}
        self.received_set: Set[int] = set()        # All received seq nums
        self.delivered_set: Set[int] = set()        # Delivered to application

        # RTT estimator
        self.rtt_estimator = RTTEstimator()

        # Statistics
        self.packets_sent: int = 0
        self.packets_received: int = 0
        self.retransmissions: int = 0
        self.packets_lost: int = 0

        # Logger
        self._log = logger or ProtocolLogger(setup_logger("reliability"))

    @property
    def can_send(self) -> bool:
        """Whether the send window has room for more packets."""
        return len(self.send_window) < self.send_window_size

    @property
    def bytes_in_flight(self) -> int:
        """Total payload bytes of unacknowledged packets."""
        return sum(
            len(info.packet.payload) for info in self.send_window.values()
            if not info.acked
        )

    def set_window_size(self, size: int):
        """Update window size (called by congestion controller)."""
        self.send_window_size = max(1, size)

    def prepare_send(self, packet: Packet) -> Packet:
        """
        Assign sequence number and register packet for tracking.
        Returns the packet with seq_num set.
        """
        packet.seq_num = self.next_seq_num
        self.next_seq_num += 1

        now = time.monotonic()
        self.send_window[packet.seq_num] = SentPacketInfo(
            packet=packet,
            send_time=now,
            next_retransmit_time=now + self.rtt_estimator.rto,
        )
        self.packets_sent += 1

        self._log.data(
            f"Prepared packet seq={packet.seq_num}",
            seq_num=packet.seq_num,
            stream_id=packet.stream_id,
        )
        return packet

    def process_ack(self, ack_num: int) -> Optional[float]:
        """
        Process an ACK for a given sequence number.
        Returns the RTT sample if this was a first ACK (not retransmit), else None.
        """
        if ack_num not in self.send_window:
            return None

        info = self.send_window[ack_num]
        if info.acked:
            return None

        info.acked = True
        now = time.monotonic()
        rtt_sample = None

        # Only use RTT from non-retransmitted packets (Karn's algorithm)
        if info.retransmit_count == 0:
            rtt_sample = now - info.send_time
            self.rtt_estimator.update(rtt_sample)
            self._log.ack(
                f"ACK seq={ack_num}, RTT={rtt_sample * 1000:.1f}ms",
                seq_num=ack_num,
                rtt_ms=round(rtt_sample * 1000, 1),
            )
        else:
            self._log.ack(
                f"ACK seq={ack_num} (retransmitted {info.retransmit_count}x, RTT not used)",
                seq_num=ack_num,
            )

        # Remove all packets up to and including the ACKed one that are also ACKed
        # (cleanup fully-acknowledged prefix of the window)
        self._cleanup_window()

        return rtt_sample

    def process_selective_ack(self, ack_nums: List[int]) -> List[Optional[float]]:
        """Process a batch of selective ACKs. Returns RTT samples."""
        return [self.process_ack(num) for num in ack_nums]

    def _cleanup_window(self):
        """Remove contiguously-acknowledged packets from the front of the send window."""
        while self.send_window:
            first_seq = next(iter(self.send_window))
            if self.send_window[first_seq].acked:
                del self.send_window[first_seq]
            else:
                break

    def get_retransmit_packets(self) -> List[Packet]:
        """
        Check for timed-out packets and return those needing retransmission.
        Applies exponential backoff on each retry.
        """
        now = time.monotonic()
        to_retransmit = []

        for seq_num, info in list(self.send_window.items()):
            if info.acked:
                continue
            if now >= info.next_retransmit_time:
                if info.retransmit_count >= self.MAX_RETRANSMITS:
                    self.packets_lost += 1
                    self._log.error(
                        f"Packet seq={seq_num} exceeded max retransmits, marking lost",
                        seq_num=seq_num,
                    )
                    info.acked = True  # Give up
                    continue

                info.retransmit_count += 1
                self.retransmissions += 1

                # Exponential backoff
                backoff = self.rtt_estimator.rto * (2 ** info.retransmit_count)
                backoff = min(backoff, self.rtt_estimator.max_rto)
                info.next_retransmit_time = now + backoff
                info.send_time = now

                # Mark retransmit flag
                info.packet.flags |= PacketFlags.RETRANSMIT
                to_retransmit.append(info.packet)

                self._log.retransmit(
                    f"Retransmitting seq={seq_num} (attempt {info.retransmit_count})",
                    seq_num=seq_num,
                )

        return to_retransmit

    def process_received(self, packet: Packet) -> List[Packet]:
        """
        Process a received data packet on the receive side.
        Buffers out-of-order packets and returns in-order packets
        ready for delivery to the application.
        """
        seq = packet.seq_num
        self.packets_received += 1

        if seq in self.received_set:
            # Duplicate — ignore but still ACK
            self._log.data(f"Duplicate packet seq={seq}, ignoring", seq_num=seq)
            return []

        self.received_set.add(seq)
        self.receive_buffer[seq] = packet

        # Deliver contiguous packets starting from expected_seq_num
        deliverable = []
        while self.expected_seq_num in self.receive_buffer:
            pkt = self.receive_buffer.pop(self.expected_seq_num)
            self.delivered_set.add(self.expected_seq_num)
            deliverable.append(pkt)
            self.expected_seq_num += 1

        if deliverable:
            self._log.data(
                f"Delivered {len(deliverable)} packets, next expected={self.expected_seq_num}",
                seq_num=self.expected_seq_num,
            )

        return deliverable

    def create_ack_packet(self, stream_id: int = 0) -> Packet:
        """Create an ACK packet acknowledging all received packets."""
        # Selective ACK: include info about out-of-order received packets
        # The ack_num is the highest contiguous seq delivered
        ack_num = self.expected_seq_num - 1 if self.expected_seq_num > 0 else 0

        # Encode selective ACK info in payload (list of received-but-not-yet-deliverable seqs)
        import json
        sack_data = sorted(self.receive_buffer.keys())
        payload = json.dumps({"sack": sack_data}).encode("utf-8") if sack_data else b""

        return Packet(
            packet_type=PacketType.ACK,
            stream_id=stream_id,
            ack_num=ack_num,
            flags=PacketFlags.ACK_FLAG | (PacketFlags.SELECTIVE_ACK if sack_data else PacketFlags.NONE),
            window_size=self.send_window_size,
            payload=payload,
        )

    def get_stats(self) -> dict:
        """Return reliability statistics."""
        return {
            "packets_sent": self.packets_sent,
            "packets_received": self.packets_received,
            "retransmissions": self.retransmissions,
            "packets_lost": self.packets_lost,
            "window_size": self.send_window_size,
            "in_flight": len([i for i in self.send_window.values() if not i.acked]),
            "avg_rtt_ms": round(self.rtt_estimator.avg_rtt * 1000, 2),
            "srtt_ms": round(self.rtt_estimator.srtt * 1000, 2),
            "rto_ms": round(self.rtt_estimator.rto * 1000, 2),
        }
