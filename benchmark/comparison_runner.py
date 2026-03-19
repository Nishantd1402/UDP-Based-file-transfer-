"""
Benchmark comparison runner.

Runs file transfers across multiple transport modes and generates
a comparison report with throughput, latency, and system resource metrics.
"""

import asyncio
import json
import os
import time
from typing import Dict, List, Optional

from core.logger import setup_logger
from core.tcp_transport import TCPTransport
from core.transport_interface import TransferMetrics, TransportMode
from core.udp_transport import UDPTransport


logger = setup_logger("benchmark")


class ComparisonRunner:
    """
    Runs file transfers across transport modes and compares their performance.

    For each mode, it starts a receiver and sender as asyncio tasks on localhost,
    collects metrics, and produces a comparison report.
    """

    def __init__(self, base_port: int = 9000):
        self.base_port = base_port
        self.results: Dict[str, TransferMetrics] = {}

    async def run_udp_transfer(
        self, filepath: str, port: int, output_dir: str
    ) -> TransferMetrics:
        """Run a UDP file transfer and return metrics."""
        sender = UDPTransport()
        receiver = UDPTransport()

        async def do_receive():
            await receiver.listen("127.0.0.1", port)
            return await receiver.receive_file(output_dir)

        async def do_send():
            await asyncio.sleep(0.5)  # Let receiver start first
            await sender.connect("127.0.0.1", port)
            return await sender.send_file(filepath)

        recv_task = asyncio.create_task(do_receive())
        send_task = asyncio.create_task(do_send())

        send_metrics = await send_task
        recv_metrics = await recv_task

        await sender.close()
        await receiver.close()

        # Use sender metrics (has more data)
        return send_metrics

    async def run_tcp_transfer(
        self, filepath: str, port: int, output_dir: str
    ) -> TransferMetrics:
        """Run a TCP file transfer and return metrics."""
        sender = TCPTransport()
        receiver = TCPTransport()

        async def do_receive():
            await receiver.listen("127.0.0.1", port)
            return await receiver.receive_file(output_dir)

        async def do_send():
            await asyncio.sleep(0.5)  # Let receiver start first
            await sender.connect("127.0.0.1", port)
            return await sender.send_file(filepath)

        recv_task = asyncio.create_task(do_receive())
        send_task = asyncio.create_task(do_send())

        send_metrics = await send_task
        recv_metrics = await recv_task

        await sender.close()
        await receiver.close()

        return send_metrics

    async def run_webrtc_transfer(
        self, filepath: str, port: int, output_dir: str
    ) -> TransferMetrics:
        """Run a WebRTC file transfer with an embedded signaling server."""
        from signaling.signaling_server import SignalingServer
        from core.webrtc_transport import WebRTCTransport

        # Start embedded signaling server on a dedicated port
        signaling_port = port + 100  # e.g., 9102 to avoid conflicts
        signaling_server = SignalingServer(host="127.0.0.1", port=signaling_port)
        runner = await signaling_server.start()

        signaling_url = f"http://127.0.0.1:{signaling_port}"

        try:
            sender = WebRTCTransport(signaling_url=signaling_url)
            receiver = WebRTCTransport(signaling_url=signaling_url)

            async def do_receive():
                await receiver.listen("127.0.0.1", port)
                return await receiver.receive_file(output_dir)

            async def do_send():
                await asyncio.sleep(1.0)  # Let receiver connect to signaling first
                await sender.connect("127.0.0.1", port)
                return await sender.send_file(filepath)

            recv_task = asyncio.create_task(do_receive())
            send_task = asyncio.create_task(do_send())

            send_metrics = await send_task
            recv_metrics = await recv_task

            await sender.close()
            await receiver.close()

            return send_metrics
        finally:
            await runner.cleanup()

    async def run_comparison(
        self,
        filepath: str,
        output_dir: str = "./benchmark_output",
        modes: Optional[List[str]] = None,
    ) -> Dict[str, TransferMetrics]:
        """
        Run file transfers across all specified modes and collect metrics.

        Args:
            filepath: Path to the file to transfer
            output_dir: Directory for received files
            modes: List of transport modes to test (default: ["udp", "tcp"])
        """
        if modes is None:
            modes = ["udp", "tcp"]

        os.makedirs(output_dir, exist_ok=True)
        file_size = os.path.getsize(filepath)

        print(f"\n{'='*60}")
        print(f"BENCHMARK: {os.path.basename(filepath)} ({file_size / (1024*1024):.1f} MB)")
        print(f"{'='*60}\n")

        port = self.base_port

        for mode in modes:
            mode_output = os.path.join(output_dir, mode)
            os.makedirs(mode_output, exist_ok=True)

            print(f"[{mode.upper()}] Running transfer...")
            try:
                if mode == "udp":
                    metrics = await self.run_udp_transfer(filepath, port, mode_output)
                elif mode == "tcp":
                    metrics = await self.run_tcp_transfer(filepath, port + 1, mode_output)
                elif mode == "webrtc":
                    metrics = await self.run_webrtc_transfer(filepath, port + 2, mode_output)
                else:
                    print(f"  [SKIP] Unknown mode: {mode}")
                    continue

                self.results[mode] = metrics
                print(f"  Throughput: {metrics.throughput_mb_s:.2f} MB/s "
                      f"({metrics.throughput_mbps:.2f} Mbps)")
                print(f"  Duration:  {metrics.transfer_duration:.3f}s")
                if mode == "udp":
                    print(f"  RTT avg:   {metrics.avg_rtt_ms:.2f}ms")
                    print(f"  Retransmissions: {metrics.retransmissions}")
                print()

            except Exception as e:
                print(f"  [ERROR] {mode} transfer failed: {e}")
                import traceback
                traceback.print_exc()
                print()

        return self.results

    def generate_report(self, output_path: str = "benchmark_report.json"):
        """Generate a JSON comparison report."""
        report = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "results": {
                mode: metrics.to_dict()
                for mode, metrics in self.results.items()
            },
        }

        # Print table
        print(f"\n{'='*60}")
        print("COMPARISON RESULTS")
        print(f"{'='*60}")
        print(f"{'Metric':<25} ", end="")
        for mode in self.results:
            print(f"{'| ' + mode.upper():<15}", end="")
        print()
        print("-" * (25 + 15 * len(self.results)))

        metrics_to_show = [
            ("Throughput (MB/s)", "throughput_mb_s"),
            ("Throughput (Mbps)", "throughput_mbps"),
            ("Duration (s)", "transfer_duration"),
            ("Avg RTT (ms)", "avg_rtt_ms"),
            ("Packet Loss Rate", "packet_loss_rate"),
            ("Retransmissions", "retransmissions"),
        ]

        for label, key in metrics_to_show:
            print(f"{label:<25} ", end="")
            for mode in self.results:
                val = getattr(self.results[mode], key, "N/A")
                if isinstance(val, float):
                    print(f"{'| ' + f'{val:.3f}':<15}", end="")
                else:
                    print(f"{'| ' + str(val):<15}", end="")
            print()

        print(f"{'='*60}\n")

        # Save JSON
        with open(output_path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Report saved to: {output_path}")

        return report
