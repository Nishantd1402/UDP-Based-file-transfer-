# UDP File Transfer - Cross-Network Modifications

## Step 1: [DONE] Signaling integration for UDP
- Params, WS client, basic STUN added to UDPTransport
- --room arg added to CLI send/receive

## Step 2: [IN PROGRESS] Signaling flow in connect/listen
- If room provided, exchange endpoints via signaling, hole punch
- Fallback to direct for LAN

## Step 2: Add local network discovery (mDNS/broadcast) for same WiFi
- Use zeroconf for auto peer discovery on LAN

## Step 3: Add STUN client for public endpoint discovery
- Integrate pystun3 for NAT traversal info

## Step 4: Implement UDP hole punching
- Simultaneous sendto from both endpoints

## Step 5: Update main.py CLI
- Add --signaling-url --room for all transports
- Auto-detect LAN mode vs NAT mode

## Step 6: Testing & Benchmarks
- Test same WiFi (direct)
- Test different networks (hole punching)
- Update benchmarks

## Step 7: Documentation
- Update README.md with new usage
