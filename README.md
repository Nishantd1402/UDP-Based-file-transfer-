# P2P File Transfer System

A modular, production-grade peer-to-peer file transfer system with three transport modes and a custom QUIC-like reliability layer.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        CLI (main.py)                        │
│              send | receive | benchmark | signaling         │
├─────────────────────────────────────────────────────────────┤
│                   Transport Interface                       │
│                 (transport_interface.py)                     │
├──────────────┬──────────────┬───────────────────────────────┤
│  UDP Mode    │  TCP Mode    │  WebRTC Mode                  │
│              │              │                               │
│  ┌────────┐  │  Native TCP  │  ┌───────────┐  ┌──────────┐ │
│  │Reliab. │  │  reliability │  │DataChannel│  │Signaling │ │
│  │ Layer  │  │              │  │ (aiortc)  │  │ Server   │ │
│  ├────────┤  │              │  └───────────┘  │(WebSocket│ │
│  │Congest.│  │              │                 │  relay)  │ │
│  │Control │  │              │                 └──────────┘ │
│  ├────────┤  │              │                               │
│  │Stream  │  │              │                               │
│  │Manager │  │              │                               │
│  └────────┘  │              │                               │
├──────────────┴──────────────┴───────────────────────────────┤
│                   Packet Layer (packet.py)                   │
│              Binary format, CRC32, serialization            │
├─────────────────────────────────────────────────────────────┤
│                     Benchmark Suite                          │
│           metrics_collector.py | comparison_runner.py        │
└─────────────────────────────────────────────────────────────┘
```

## Transport Modes

| Feature | UDP (Custom) | TCP (Native) | WebRTC |
|---------|-------------|-------------|--------|
| Reliability | Custom (Selective ACK, retransmit) | OS TCP stack | SCTP/DataChannel |
| Congestion | AIMD (Slow Start → Congestion Avoidance) | OS TCP | WebRTC built-in |
| Multiplexing | Stream-level (QUIC-like) | Single stream | Single DataChannel |
| NAT Traversal | No | No | Yes (STUN) |
| Use Case | Full control, research | Baseline comparison | P2P through NATs |

## Packet Format

```
23-byte header (Big-Endian):
┌────────────────┬─────────┬──────┬───────┐
│ Magic (2B)     │ Ver(1B) │Typ(1)│Flg(1) │
├────────────────┴─────────┼──────┴───────┤
│ Stream ID (2B)           │ Seq Num (4B) │
├──────────────────────────┼──────────────┤
│ Ack Num (4B)             │ Window (2B)  │
├──────────────────────────┼──────────────┤
│ Payload Length (2B)      │ CRC32 (4B)   │
├──────────────────────────┴──────────────┤
│ Payload (up to 1400 bytes)              │
└─────────────────────────────────────────┘

Types: SYN(0x01) SYN_ACK(0x02) ACK(0x03) DATA(0x04)
       FIN(0x05) FILE_META(0x06) HASH_VERIFY(0x07)
       NACK(0x08) HEARTBEAT(0x09) RST(0x0A)

Flags: ACK(0x01) RETRANSMIT(0x02) ENCRYPTED(0x04)
       FINAL_CHUNK(0x08) SELECTIVE_ACK(0x10)
```

## Protocol Flow

```
Sender                              Receiver
  │                                    │
  │──── SYN ──────────────────────────>│  Connection
  │<─── SYN_ACK ──────────────────────│  Handshake
  │──── ACK ──────────────────────────>│
  │                                    │
  │──── FILE_META ────────────────────>│  Metadata
  │<─── ACK ──────────────────────────│
  │                                    │
  │──── DATA (seq=0) ────────────────>│
  │──── DATA (seq=1) ────────────────>│  Data
  │<─── ACK (ack=0) ─────────────────│  Transfer
  │──── DATA (seq=2) ────────────────>│  (sliding
  │<─── ACK (ack=1,2) ───────────────│   window)
  │    ...                             │
  │──── DATA (seq=N, FINAL) ─────────>│
  │                                    │
  │──── FIN ──────────────────────────>│  Teardown
  │<─── HASH_VERIFY ─────────────────│
  │                                    │
```

## AIMD Congestion Control

```
cwnd │
     │        ssthresh
     │            │
     │      ╱─────┤·····  Congestion Avoidance (linear)
     │     ╱      │
     │    ╱       │         ╲ Loss detected!
     │   ╱        │          ╲
     │  ╱  Slow   │           ├─ ssthresh = cwnd/2
     │ ╱   Start  │           ├─ cwnd = ssthresh (or 1 on timeout)
     │╱  (exponential)        │
     └────────────────────── time
```

## Installation

```bash
pip install -r requirements.txt
```

## Usage

# UDP File Transfer with Cross-Network Support

P2P file transfer using raw UDP with QUIC-like reliability, TCP fallback, and WebRTC.

## Features
- Reliable UDP with ACKs, retransmission, congestion control
- Stream multiplexing
- SHA256 integrity verification
- Resume support
- Cross-network via signaling + STUN + hole punching
- Benchmarks TCP/UDP/WebRTC

## Usage

### Direct LAN (default - no signaling needed)
```bash
# Terminal 1 (receiver)
python main.py receive --transport=udp --port=9000

# Terminal 2 (sender)
python main.py send test.pdf --transport=udp --peer 127.0.0.1:9000
```

### Cross-Network NAT Traversal (requires signaling server)
```bash
# Terminal 1: Signaling server (public VPS)
python main.py signaling --port=8765

# Terminal 2 (receiver)
python main.py receive --transport=udp --port=9000 --signaling-url ws://your-server-ip:8765 --room=myroom

# Terminal 3 (sender)
python main.py send test.pdf --transport=udp --peer 0.0.0.0:9000 --signaling-url ws://your-server-ip:8765 --room=myroom
```
*Note: Direct mode (--signaling-url omitted/default empty) for LAN/same network. Signaling for NAT hole-punching.*

## Signaling Flow
1. Both peers connect WS to signaling/?room=myroom
2. Exchange local/public UDP endpoints (STUN)
3. Hole punching: send dummy SYN packets
4. Direct UDP connection + custom reliability

Works for symmetric/cone NAT. Relay fallback optional.

Tested on Windows/Linux.
```bash
# Terminal 1: Receiver
python main.py receive --transport=udp --port=9000

# Terminal 2: Sender
python main.py send myfile.zip --transport=udp --peer=127.0.0.1:9000
```

### TCP File Transfer
```bash
# Terminal 1: Receiver
python main.py receive --transport=tcp --port=9001

# Terminal 2: Sender
python main.py send myfile.zip --transport=tcp --peer=127.0.0.1:9001
```

### WebRTC File Transfer
```bash
# Terminal 1: Signaling Server
python main.py signaling --port=8765

# Terminal 2: Receiver
python main.py receive --transport=webrtc --port=9002

# Terminal 3: Sender
python main.py send myfile.zip --transport=webrtc --peer=127.0.0.1:9002
```

### Benchmark Comparison
```bash
# Run UDP vs TCP comparison
python main.py benchmark --file=testfile.bin --modes=udp,tcp
```

## Running Tests

```bash
python -m pytest tests/ -v
```

## Project Structure

```
├── main.py                          # CLI entry point
├── requirements.txt                 # Dependencies
├── pyproject.toml                   # Pytest config
├── core/
│   ├── packet.py                    # Binary packet format & serialization
│   ├── transport_interface.py       # Abstract transport API & metrics
│   ├── udp_transport.py             # UDP transport with custom reliability
│   ├── tcp_transport.py             # TCP transport (native reliability)
│   ├── webrtc_transport.py          # WebRTC DataChannel transport
│   ├── reliability_layer.py         # ACKs, retransmission, sliding window
│   ├── congestion_control.py        # AIMD congestion controller
│   ├── stream_manager.py            # Stream multiplexing
│   └── logger.py                    # Structured JSON logging
├── signaling/
│   └── signaling_server.py          # WebSocket signaling for WebRTC
├── benchmark/
│   ├── metrics_collector.py         # Real-time performance metrics
│   └── comparison_runner.py         # Multi-mode benchmark runner
└── tests/
    ├── test_packet.py               # Packet serialization tests
    ├── test_reliability.py          # Reliability layer tests
    ├── test_congestion.py           # Congestion control tests
    └── test_transfer.py             # End-to-end transfer tests
```

## Design Decisions

| Decision | Rationale | Tradeoff |
|----------|-----------|----------|
| 1400B payload | Avoids IP fragmentation (MTU ~1500) | More packets for large files |
| AIMD over BBR | Simpler implementation | Less optimal in high-BDP networks |
| Selective ACK | Reduces spurious retransmissions | More complex than cumulative ACK |
| Per-stream reliability | Isolates head-of-line blocking (QUIC-like) | More state to manage |
| CRC32 packet checksum | Fast, sufficient for corruption detection | Not cryptographic—SHA256 for file verification |
| JSON file metadata | Extensible, easy to debug | Slightly larger than binary |

## Metrics Collected

- **Throughput**: MB/s and Mbps
- **RTT**: Average, min, max (Jacobson/Karels estimation)
- **Packet Loss Rate**: Lost / sent ratio
- **Retransmissions**: Count of retransmitted packets
- **CPU Usage**: Process-level CPU percentage
- **Memory Usage**: Average and peak RSS
- **Transfer Duration**: Wall-clock time
