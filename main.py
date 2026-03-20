"""
CLI entry point for the UDP file transfer system.

Commands:
    send <file> --transport=udp|tcp|webrtc --peer=<ip:port>
    receive --transport=udp|tcp|webrtc --port=<port>
    benchmark --file=<file> --peer=<ip:port>
    signaling --port=<port>
"""

import argparse
import asyncio
import os
import sys

def create_transport(mode: str, debug: bool = False, signaling_url: str = "", room: str = ""):
    """Factory function to create the appropriate transport."""
    if mode == "udp":
        from core.udp_transport import UDPTransport
        return UDPTransport(signaling_url=signaling_url, room=room, debug=debug)
    elif mode == "tcp":
        from core.tcp_transport import TCPTransport
        return TCPTransport(debug=debug)
    elif mode == "webrtc":
        from core.webrtc_transport import WebRTCTransport
        return WebRTCTransport(signaling_url=signaling_url or "ws://localhost:8765", debug=debug)
    else:
        raise ValueError(f"Unknown transport mode: {mode}")


async def cmd_send(args):
    """Handle the 'send' command."""
    filepath = args.file
    if not os.path.exists(filepath):
        print(f"Error: file not found: {filepath}")
        sys.exit(1)

    host, port = parse_peer(args.peer)
    transport = create_transport(
        args.transport, debug=args.debug,
        signaling_url=args.signaling_url,
        room=args.room,
    )

    print(f"Sending '{filepath}' via {args.transport.upper()} to {host}:{port}")
    file_size = os.path.getsize(filepath)
    print(f"File size: {file_size / (1024*1024):.2f} MB")

    # Progress display
    def on_progress(done: int, total: int):
        pct = (done / total) * 100 if total > 0 else 0
        bar_len = 40
        filled = int(bar_len * done / total) if total > 0 else 0
        bar = "█" * filled + "░" * (bar_len - filled)
        print(f"\r  [{bar}] {pct:.1f}% ({done/(1024*1024):.1f}/{total/(1024*1024):.1f} MB)", end="", flush=True)

    transport.set_progress_callback(on_progress)

    try:
        await transport.connect(host, port)
        metrics = await transport.send_file(filepath)
        print(f"\n\nTransfer complete!")
        print(f"  Throughput: {metrics.throughput_mb_s:.2f} MB/s ({metrics.throughput_mbps:.2f} Mbps)")
        print(f"  Duration:  {metrics.transfer_duration:.3f}s")
        if args.transport == "udp":
            print(f"  RTT avg:   {metrics.avg_rtt_ms:.2f}ms")
            print(f"  Retransmissions: {metrics.retransmissions}")
            print(f"  Packet loss:     {metrics.packet_loss_rate:.4f}")
    except Exception as e:
        print(f"\nError: {e}")
        if args.debug:
            import traceback
            traceback.print_exc()
        sys.exit(1)
    finally:
        await transport.close()


async def cmd_receive(args):
    """Handle the 'receive' command."""
    host = args.host
    port = args.port
    output_dir = args.output

    os.makedirs(output_dir, exist_ok=True)
    transport = create_transport(
        args.transport, debug=args.debug,
        signaling_url=args.signaling_url,
    )

    print(f"Receiving via {args.transport.upper()} on {host}:{port}")
    print(f"Output directory: {output_dir}")

    # Progress display
    def on_progress(done: int, total: int):
        pct = (done / total) * 100 if total > 0 else 0
        bar_len = 40
        filled = int(bar_len * done / total) if total > 0 else 0
        bar = "█" * filled + "░" * (bar_len - filled)
        print(f"\r  [{bar}] {pct:.1f}% ({done/(1024*1024):.1f}/{total/(1024*1024):.1f} MB)", end="", flush=True)

    transport.set_progress_callback(on_progress)

    try:
        await transport.listen(host, port)
        metrics = await transport.receive_file(output_dir)
        print(f"\n\nReceive complete!")
        print(f"  Throughput: {metrics.throughput_mb_s:.2f} MB/s ({metrics.throughput_mbps:.2f} Mbps)")
        print(f"  Duration:  {metrics.transfer_duration:.3f}s")
    except Exception as e:
        print(f"\nError: {e}")
        if args.debug:
            import traceback
            traceback.print_exc()
        sys.exit(1)
    finally:
        await transport.close()


async def cmd_benchmark(args):
    """Handle the 'benchmark' command."""
    from benchmark.comparison_runner import ComparisonRunner

    filepath = args.file
    if not os.path.exists(filepath):
        print(f"Error: file not found: {filepath}")
        sys.exit(1)

    modes = args.modes.split(",") if args.modes else ["udp", "tcp"]
    runner = ComparisonRunner(base_port=args.base_port)

    try:
        await runner.run_comparison(
            filepath=filepath,
            output_dir=args.output,
            modes=modes,
        )
        runner.generate_report(output_path=args.report)
    except Exception as e:
        print(f"Benchmark error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


async def cmd_signaling(args):
    """Handle the 'signaling' command."""
    from signaling.signaling_server import SignalingServer

    server = SignalingServer(host=args.host, port=args.port)
    print(f"Starting signaling server on ws://{args.host}:{args.port}")
    runner = await server.start()
    try:
        await asyncio.Event().wait()  # Run forever
    except KeyboardInterrupt:
        print("\nShutting down signaling server...")
        await runner.cleanup()


def parse_peer(peer_str: str):
    """Parse 'host:port' string into (host, port) tuple."""
    if ":" in peer_str:
        parts = peer_str.rsplit(":", 1)
        return parts[0], int(parts[1])
    return peer_str, 9000  # Default port


def main():
    parser = argparse.ArgumentParser(
        prog="file_transfer",
        description="P2P File Transfer System with UDP/TCP/WebRTC",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # UDP transfer
  python main.py receive --transport=udp --port=9000
  python main.py send myfile.zip --transport=udp --peer=127.0.0.1:9000

  # TCP transfer
  python main.py receive --transport=tcp --port=9001
  python main.py send myfile.zip --transport=tcp --peer=127.0.0.1:9001

  # WebRTC (requires signaling server)
  python main.py signaling --port=8765
  python main.py receive --transport=webrtc --port=9002
  python main.py send myfile.zip --transport=webrtc --peer=127.0.0.1:9002

  # Benchmark comparison
  python main.py benchmark --file=testfile.bin --modes=udp,tcp
        """,
    )

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # ─── Send ───────────────────────────────────────────────────
    send_parser = subparsers.add_parser("send", help="Send a file to a peer")
    send_parser.add_argument("file", help="File to send")
    send_parser.add_argument(
        "--transport", "-t", default="udp",
        choices=["udp", "tcp", "webrtc"],
        help="Transport mode (default: udp)",
    )
    send_parser.add_argument(
        "--peer", "-p", required=True,
        help="Peer address (host:port)",
    )
    send_parser.add_argument("--debug", "-d", action="store_true", help="Enable debug logging")
    send_parser.add_argument(
        "--signaling-url", default="",
        help="Optional signaling server URL for UDP NAT traversal (direct LAN if omitted)",
    )
    send_parser.add_argument(
        "--room", default="",
        help="Signaling room name (used if --signaling-url provided)",
    )

    # ─── Receive ────────────────────────────────────────────────
    recv_parser = subparsers.add_parser("receive", help="Receive a file from a peer")
    recv_parser.add_argument(
        "--transport", "-t", default="udp",
        choices=["udp", "tcp", "webrtc"],
        help="Transport mode (default: udp)",
    )
    recv_parser.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    recv_parser.add_argument("--port", type=int, default=9000, help="Bind port (default: 9000)")
    recv_parser.add_argument(
        "--output", "-o", default="./received",
        help="Output directory (default: ./received)",
    )
    recv_parser.add_argument("--debug", "-d", action="store_true", help="Enable debug logging")
    recv_parser.add_argument(
        "--signaling-url", default="",
        help="Optional signaling server URL for UDP NAT traversal (direct LAN if omitted)",
    )
    recv_parser.add_argument(
        "--room", default="",
        help="Signaling room name (used if --signaling-url provided)",
    )

    # ─── Benchmark ──────────────────────────────────────────────
    bench_parser = subparsers.add_parser("benchmark", help="Run benchmark comparison")
    bench_parser.add_argument("--file", "-f", required=True, help="File to transfer")
    bench_parser.add_argument(
        "--modes", "-m", default="udp,tcp",
        help="Comma-separated transport modes (default: udp,tcp)",
    )
    bench_parser.add_argument(
        "--output", "-o", default="./benchmark_output",
        help="Output directory (default: ./benchmark_output)",
    )
    bench_parser.add_argument(
        "--report", "-r", default="benchmark_report.json",
        help="Report output path (default: benchmark_report.json)",
    )
    bench_parser.add_argument(
        "--base-port", type=int, default=9000,
        help="Base port for transfers (default: 9000)",
    )

    # ─── Signaling ──────────────────────────────────────────────
    sig_parser = subparsers.add_parser("signaling", help="Start the WebRTC signaling server")
    sig_parser.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    sig_parser.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")

    args = parser.parse_args()

    if args.command is None:
        parser.print_help()
        sys.exit(1)

    # Run the appropriate command
    if args.command == "send":
        asyncio.run(cmd_send(args))
    elif args.command == "receive":
        asyncio.run(cmd_receive(args))
    elif args.command == "benchmark":
        asyncio.run(cmd_benchmark(args))
    elif args.command == "signaling":
        asyncio.run(cmd_signaling(args))


if __name__ == "__main__":
    main()
