"""
Unit tests for the reliability layer.
"""

import time
import pytest
from core.packet import Packet, PacketFlags, PacketType
from core.reliability_layer import ReliabilityLayer, RTTEstimator


class TestRTTEstimator:
    """Tests for the Jacobson/Karels RTT estimator."""

    def test_first_sample_initializes(self):
        est = RTTEstimator()
        est.update(0.1)  # 100ms
        assert est.has_sample
        assert est.srtt == 0.1
        assert est.rttvar == 0.05  # srtt/2
        assert est.rto > 0

    def test_multiple_samples_converge(self):
        est = RTTEstimator()
        for _ in range(10):
            est.update(0.05)  # 50ms stable RTT
        assert abs(est.srtt - 0.05) < 0.01
        assert est.samples == 10

    def test_rto_bounds(self):
        est = RTTEstimator()
        est.update(0.001)  # Very low RTT
        assert est.rto >= est.min_rto

        est2 = RTTEstimator()
        est2.update(100.0)  # Very high RTT
        assert est2.rto <= est2.max_rto

    def test_stats(self):
        est = RTTEstimator()
        est.update(0.1)
        est.update(0.2)
        est.update(0.15)
        assert est.min_rtt == 0.1
        assert est.max_rtt == 0.2
        assert abs(est.avg_rtt - 0.15) < 0.001


class TestReliabilityLayer:
    """Tests for the reliability layer."""

    def test_sequence_assignment(self):
        rl = ReliabilityLayer(window_size=10)
        pkt1 = rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"a"))
        pkt2 = rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"b"))
        assert pkt1.seq_num == 0
        assert pkt2.seq_num == 1
        assert rl.packets_sent == 2

    def test_ack_processing(self):
        rl = ReliabilityLayer(window_size=10)
        pkt = rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"a"))
        rtt = rl.process_ack(pkt.seq_num)
        assert rtt is not None
        assert rtt >= 0
        assert len(rl.send_window) == 0  # Cleaned up

    def test_duplicate_ack_ignored(self):
        rl = ReliabilityLayer(window_size=10)
        pkt = rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"a"))
        rtt1 = rl.process_ack(pkt.seq_num)
        rtt2 = rl.process_ack(pkt.seq_num)
        assert rtt1 is not None
        assert rtt2 is None  # Duplicate — ignored

    def test_window_full(self):
        rl = ReliabilityLayer(window_size=3)
        for i in range(3):
            rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"x"))
        assert not rl.can_send

    def test_receive_in_order(self):
        rl = ReliabilityLayer()
        results = []
        for i in range(5):
            pkt = Packet(packet_type=PacketType.DATA, seq_num=i, payload=f"pkt{i}".encode())
            delivered = rl.process_received(pkt)
            results.extend(delivered)
        assert len(results) == 5
        assert rl.expected_seq_num == 5

    def test_receive_out_of_order(self):
        rl = ReliabilityLayer()
        # Send packets 0, 2, 1 — only 0 should be delivered immediately
        d0 = rl.process_received(Packet(packet_type=PacketType.DATA, seq_num=0, payload=b"0"))
        assert len(d0) == 1

        d2 = rl.process_received(Packet(packet_type=PacketType.DATA, seq_num=2, payload=b"2"))
        assert len(d2) == 0  # Out of order, buffered

        d1 = rl.process_received(Packet(packet_type=PacketType.DATA, seq_num=1, payload=b"1"))
        assert len(d1) == 2  # Both 1 and 2 delivered now

    def test_duplicate_receive_ignored(self):
        rl = ReliabilityLayer()
        pkt = Packet(packet_type=PacketType.DATA, seq_num=0, payload=b"data")
        d1 = rl.process_received(pkt)
        d2 = rl.process_received(pkt)
        assert len(d1) == 1
        assert len(d2) == 0  # Duplicate

    def test_create_ack_packet(self):
        rl = ReliabilityLayer()
        rl.process_received(Packet(packet_type=PacketType.DATA, seq_num=0, payload=b"a"))
        rl.process_received(Packet(packet_type=PacketType.DATA, seq_num=1, payload=b"b"))
        ack = rl.create_ack_packet(stream_id=1)
        assert ack.packet_type == PacketType.ACK
        assert ack.ack_num == 1
        assert ack.stream_id == 1

    def test_retransmit_detection(self):
        rl = ReliabilityLayer(window_size=10)
        # Override RTO to be very short for testing
        rl.rtt_estimator.rto = 0.001
        rl.rtt_estimator.has_sample = True

        pkt = rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"data"))
        # Force the timeout by setting next_retransmit_time in the past
        rl.send_window[pkt.seq_num].next_retransmit_time = time.monotonic() - 1

        retransmits = rl.get_retransmit_packets()
        assert len(retransmits) == 1
        assert retransmits[0].is_retransmit
        assert rl.retransmissions == 1

    def test_stats(self):
        rl = ReliabilityLayer(window_size=32)
        rl.prepare_send(Packet(packet_type=PacketType.DATA, payload=b"test"))
        stats = rl.get_stats()
        assert stats["packets_sent"] == 1
        assert stats["window_size"] == 32
