"""
WebSocket-based signaling server for WebRTC peer connection establishment.

Provides room-based pairing: the first peer creates a room, the second joins it.
Messages are relayed between the two peers for SDP offer/answer and ICE candidate exchange.
"""

import asyncio
import json
import logging
from collections import defaultdict
from typing import Dict, Set
from urllib.parse import parse_qs, urlparse

import aiohttp
from aiohttp import web


logger = logging.getLogger("signaling_server")


class SignalingServer:
    """
    WebSocket signaling server for WebRTC.
    
    Protocol:
    - Peers connect to ws://host:port?room=<room_name>
    - First peer in a room waits for the second
    - Messages are JSON: {"type": "offer"|"answer"|"candidate", "data": {...}}
    - Messages are relayed to the other peer in the same room
    """

    def __init__(self, host: str = "0.0.0.0", port: int = 8765):
        self.host = host
        self.port = port
        self.rooms: Dict[str, list] = defaultdict(list)
        self.app = web.Application()
        self.app.router.add_get("/", self._websocket_handler)
        self.app.router.add_get("/health", self._health_handler)

    async def _health_handler(self, request: web.Request) -> web.Response:
        """Health check endpoint."""
        return web.json_response({
            "status": "ok",
            "active_rooms": len(self.rooms),
            "total_connections": sum(len(peers) for peers in self.rooms.values()),
        })

    async def _websocket_handler(self, request: web.Request) -> web.WebSocketResponse:
        """Handle WebSocket connections for signaling."""
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        # Extract room from query params
        room = request.query.get("room", "default")
        peers = self.rooms[room]

        if len(peers) >= 2:
            await ws.send_json({"type": "error", "data": "Room is full"})
            await ws.close()
            return ws

        peers.append(ws)
        peer_index = len(peers) - 1
        logger.info(f"Peer {peer_index} joined room '{room}' ({len(peers)}/2)")

        try:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    # Relay to the other peer in the room
                    for i, peer in enumerate(peers):
                        if peer != ws and not peer.closed:
                            await peer.send_json(data)
                            logger.debug(
                                f"Relayed {data.get('type', '?')} from peer {peer_index} "
                                f"to peer {i} in room '{room}'"
                            )
                elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                    break
        except Exception as e:
            logger.error(f"Error in room '{room}': {e}")
        finally:
            if ws in peers:
                peers.remove(ws)
            if not peers:
                del self.rooms[room]
            logger.info(f"Peer left room '{room}' ({len(self.rooms.get(room, []))}/2)")

        return ws

    async def start(self):
        """Start the signaling server."""
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        logger.info(f"Signaling server running on ws://{self.host}:{self.port}")
        return runner

    def run(self):
        """Run the signaling server (blocking)."""
        logging.basicConfig(level=logging.INFO)
        web.run_app(self.app, host=self.host, port=self.port)


def main():
    """Entry point for standalone signaling server."""
    import argparse
    parser = argparse.ArgumentParser(description="WebRTC Signaling Server")
    parser.add_argument("--host", default="0.0.0.0", help="Bind host")
    parser.add_argument("--port", type=int, default=8765, help="Bind port")
    args = parser.parse_args()

    server = SignalingServer(host=args.host, port=args.port)
    server.run()


if __name__ == "__main__":
    main()
