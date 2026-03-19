"""
Unit tests for the congestion control module.
"""

import pytest
from core.congestion_control import CongestionController, CongestionState


class TestCongestionController:
    """Tests for the AIMD congestion controller."""

    def test_initial_state(self):
        cc = CongestionController(initial_cwnd=2, initial_ssthresh=64)
        assert cc.cwnd == 2
        assert cc.ssthresh == 64
        assert cc.state == CongestionState.SLOW_START
        assert cc.window_size == 2

    def test_slow_start_growth(self):
        """In slow start, cwnd should increase by 1 per ACK (doubles per RTT)."""
        cc = CongestionController(initial_cwnd=1, initial_ssthresh=16)
        for i in range(4):
            cc.on_ack(i)
        # cwnd should have grown from 1 to 5 (1 + 4 ACKs)
        assert cc.cwnd == 5

    def test_slow_start_to_congestion_avoidance(self):
        """cwnd should transition to congestion avoidance at ssthresh."""
        cc = CongestionController(initial_cwnd=1, initial_ssthresh=4)
        for i in range(5):
            cc.on_ack(i)
        assert cc.state == CongestionState.CONGESTION_AVOIDANCE

    def test_congestion_avoidance_linear_growth(self):
        """In congestion avoidance, cwnd should grow by ~1/cwnd per ACK."""
        cc = CongestionController(initial_cwnd=10, initial_ssthresh=8)
        cc.state = CongestionState.CONGESTION_AVOIDANCE

        start_cwnd = cc.cwnd
        # Send one RTT worth of ACKs (10 ACKs)
        for i in range(10):
            cc.on_ack(i)

        # cwnd should have grown by approximately 1
        assert cc.cwnd > start_cwnd
        assert cc.cwnd < start_cwnd + 2  # Not too much growth

    def test_timeout_resets_cwnd(self):
        """Timeout should reset cwnd to 1 and ssthresh to cwnd/2."""
        cc = CongestionController(initial_cwnd=10, initial_ssthresh=64)
        cc.on_timeout()
        assert cc.cwnd == 1
        assert cc.ssthresh == 5  # 10 / 2
        assert cc.state == CongestionState.SLOW_START

    def test_packet_loss_multiplicative_decrease(self):
        """Loss should halve cwnd (multiplicative decrease)."""
        cc = CongestionController(initial_cwnd=20, initial_ssthresh=64)
        cc.on_packet_loss()
        assert cc.cwnd == 10
        assert cc.ssthresh == 10

    def test_triple_dup_ack_fast_recovery(self):
        """3 duplicate ACKs should trigger fast recovery."""
        cc = CongestionController(initial_cwnd=10, initial_ssthresh=64)
        # Send same ACK 3 times
        cc.on_ack(5)
        cc.on_ack(5)
        cc.on_ack(5)
        cc.on_ack(5)  # 4th time = 3 duplicates
        assert cc.state == CongestionState.FAST_RECOVERY

    def test_fast_recovery_exit(self):
        """New ACK after fast recovery should exit to congestion avoidance."""
        cc = CongestionController(initial_cwnd=10, initial_ssthresh=64)
        # Trigger fast recovery
        cc.on_ack(5)
        cc.on_ack(5)
        cc.on_ack(5)
        cc.on_ack(5)
        assert cc.state == CongestionState.FAST_RECOVERY

        # New ACK exits fast recovery
        cc.on_ack(6)
        assert cc.state == CongestionState.CONGESTION_AVOIDANCE

    def test_window_size_minimum(self):
        """Window size should never go below 1."""
        cc = CongestionController(initial_cwnd=1)
        cc.on_timeout()
        assert cc.window_size >= 1

    def test_max_cwnd(self):
        """cwnd should not exceed max_cwnd."""
        cc = CongestionController(initial_cwnd=1, initial_ssthresh=2000, max_cwnd=100)
        for i in range(200):
            cc.on_ack(i)
        assert cc.cwnd <= 100

    def test_stats(self):
        cc = CongestionController(initial_cwnd=4)
        cc.on_ack(0)
        cc.on_timeout()
        stats = cc.get_stats()
        assert stats["total_acks"] == 1
        assert stats["total_losses"] == 1
        assert "cwnd" in stats
