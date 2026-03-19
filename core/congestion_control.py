"""
AIMD (Additive Increase / Multiplicative Decrease) congestion controller.

Implements two phases:
1. Slow Start: cwnd doubles every RTT (exponential growth) until ssthresh
2. Congestion Avoidance: cwnd increases by 1/cwnd per ACK (linear growth)

On packet loss:
- ssthresh = cwnd / 2
- cwnd = ssthresh  (multiplicative decrease)
"""

from dataclasses import dataclass
from typing import Optional

from core.logger import ProtocolLogger, setup_logger


class CongestionState:
    """Congestion control state machine states."""
    SLOW_START = "slow_start"
    CONGESTION_AVOIDANCE = "congestion_avoidance"
    FAST_RECOVERY = "fast_recovery"


class CongestionController:
    """
    AIMD congestion controller modeled after TCP Reno.
    
    The controller manages the congestion window (cwnd) which limits
    the number of unacknowledged packets in flight. The window size
    is measured in number of packets (not bytes) for simplicity.
    """

    def __init__(
        self,
        initial_cwnd: int = 2,
        initial_ssthresh: int = 64,
        max_cwnd: int = 1024,
        logger: Optional[ProtocolLogger] = None,
    ):
        self.cwnd: float = initial_cwnd        # Congestion window (packets)
        self.ssthresh: int = initial_ssthresh  # Slow start threshold
        self.max_cwnd: int = max_cwnd          # Maximum window size
        self.state: str = CongestionState.SLOW_START

        # Fast recovery state
        self.dup_ack_count: int = 0
        self.last_acked_seq: int = -1

        # Statistics
        self.total_acks: int = 0
        self.total_losses: int = 0
        self.cwnd_history: list = []  # Track cwnd over time for analysis

        self._log = logger or ProtocolLogger(setup_logger("congestion"))

    @property
    def window_size(self) -> int:
        """Current effective window size (integer packets)."""
        return max(1, int(self.cwnd))

    def on_ack(self, ack_num: int):
        """
        Called when a packet is successfully acknowledged.
        Grows the window based on current state.
        """
        self.total_acks += 1

        if ack_num == self.last_acked_seq:
            # Duplicate ACK
            self.dup_ack_count += 1
            if self.dup_ack_count == 3:
                # Triple duplicate ACK — fast retransmit trigger
                self._on_loss_detected("triple_dup_ack")
                self.state = CongestionState.FAST_RECOVERY
                return
        else:
            self.dup_ack_count = 0
            self.last_acked_seq = ack_num

        if self.state == CongestionState.FAST_RECOVERY:
            # Exit fast recovery
            self.cwnd = self.ssthresh
            self.state = CongestionState.CONGESTION_AVOIDANCE
            self._log.congestion(
                f"Exiting fast recovery, cwnd={self.cwnd:.1f}",
                cwnd=round(self.cwnd, 1),
            )
            return

        if self.state == CongestionState.SLOW_START:
            # Exponential growth: cwnd += 1 per ACK (doubles per RTT)
            self.cwnd += 1
            if self.cwnd >= self.ssthresh:
                self.state = CongestionState.CONGESTION_AVOIDANCE
                self._log.congestion(
                    f"Transitioning to congestion avoidance, cwnd={self.cwnd:.1f}, ssthresh={self.ssthresh}",
                    cwnd=round(self.cwnd, 1),
                )
        elif self.state == CongestionState.CONGESTION_AVOIDANCE:
            # Additive increase: cwnd += 1/cwnd per ACK (1 MSS per RTT)
            self.cwnd += 1.0 / self.cwnd

        # Clamp
        self.cwnd = min(self.cwnd, self.max_cwnd)
        self.cwnd_history.append(round(self.cwnd, 2))

    def on_timeout(self):
        """
        Called when a retransmission timeout occurs.
        This is the most severe congestion signal.
        """
        self.total_losses += 1
        self._log.congestion(
            f"Timeout detected! cwnd={self.cwnd:.1f} -> 1, ssthresh={self.cwnd / 2:.1f}",
            cwnd=round(self.cwnd, 1),
        )
        self.ssthresh = max(2, int(self.cwnd / 2))
        self.cwnd = 1  # Reset to 1 (most aggressive response)
        self.state = CongestionState.SLOW_START
        self.dup_ack_count = 0

    def on_packet_loss(self):
        """Called when packet loss is detected (not via timeout)."""
        self._on_loss_detected("packet_loss")

    def _on_loss_detected(self, reason: str):
        """Common loss handling: multiplicative decrease."""
        self.total_losses += 1
        old_cwnd = self.cwnd

        self.ssthresh = max(2, int(self.cwnd / 2))
        self.cwnd = self.ssthresh  # Multiplicative decrease

        self._log.congestion(
            f"Loss detected ({reason}): cwnd={old_cwnd:.1f} -> {self.cwnd:.1f}, ssthresh={self.ssthresh}",
            cwnd=round(self.cwnd, 1),
        )

    def get_stats(self) -> dict:
        """Return congestion control statistics."""
        return {
            "state": self.state,
            "cwnd": round(self.cwnd, 2),
            "ssthresh": self.ssthresh,
            "total_acks": self.total_acks,
            "total_losses": self.total_losses,
            "dup_ack_count": self.dup_ack_count,
        }
