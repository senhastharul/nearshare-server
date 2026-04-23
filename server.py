"""
NearShare Relay Server
======================
Run this on any internet-accessible server (free options: Railway, Render, Fly.io).
Both phones connect here regardless of their network (WiFi, 4G, 5G, different ISPs).

Install: pip install websockets
Run:     python server.py
"""

import asyncio
import websockets
import json
import uuid
import time
import base64
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("nearshare")

# room_id -> {sender: ws, receiver: ws, created: float}
rooms = {}

# Clean up rooms older than 10 minutes
async def cleanup_rooms():
    while True:
        await asyncio.sleep(60)
        now = time.time()
        stale = [rid for rid, r in rooms.items() if now - r["created"] > 600]
        for rid in stale:
            log.info(f"Cleaning up stale room {rid}")
            del rooms[rid]

async def handler(websocket):
    client_id = str(uuid.uuid4())[:8]
    room_id = None
    role = None

    try:
        async for raw in websocket:
            try:
                msg = json.loads(raw)
            except Exception:
                await websocket.send(json.dumps({"type": "error", "msg": "Invalid JSON"}))
                continue

            mtype = msg.get("type")

            # ── CREATE ROOM (sender opens sharing) ──────────────────────────
            if mtype == "create_room":
                room_id = str(uuid.uuid4())[:6].upper()
                rooms[room_id] = {
                    "sender": websocket,
                    "receiver": None,
                    "created": time.time(),
                    "sender_name": msg.get("name", "Unknown"),
                }
                role = "sender"
                log.info(f"Room {room_id} created by {client_id}")
                await websocket.send(json.dumps({
                    "type": "room_created",
                    "room_id": room_id,
                }))

            # ── JOIN ROOM (receiver scans QR / NFC / enters code) ───────────
            elif mtype == "join_room":
                room_id = msg.get("room_id", "").upper()
                if room_id not in rooms:
                    await websocket.send(json.dumps({"type": "error", "msg": "Room not found"}))
                    continue
                room = rooms[room_id]
                if room["receiver"] is not None:
                    await websocket.send(json.dumps({"type": "error", "msg": "Room full"}))
                    continue

                room["receiver"] = websocket
                role = "receiver"
                receiver_name = msg.get("name", "Unknown")
                log.info(f"Room {room_id}: {receiver_name} joined")

                # Notify both sides they are connected
                await room["sender"].send(json.dumps({
                    "type": "peer_joined",
                    "peer_name": receiver_name,
                }))
                await websocket.send(json.dumps({
                    "type": "joined_room",
                    "room_id": room_id,
                    "peer_name": room["sender_name"],
                }))

            # ── FILE METADATA ────────────────────────────────────────────────
            elif mtype == "file_meta":
                if room_id not in rooms:
                    continue
                room = rooms[room_id]
                peer = room["receiver"] if role == "sender" else room["sender"]
                if peer:
                    await peer.send(json.dumps({
                        "type": "file_meta",
                        "name": msg.get("name"),
                        "size": msg.get("size"),
                        "mime": msg.get("mime", "application/octet-stream"),
                        "total_chunks": msg.get("total_chunks"),
                    }))

            # ── FILE CHUNK (base64 encoded binary data) ───────────────────────
            elif mtype == "chunk":
                if room_id not in rooms:
                    continue
                room = rooms[room_id]
                peer = room["receiver"] if role == "sender" else room["sender"]
                if peer:
                    await peer.send(json.dumps({
                        "type": "chunk",
                        "index": msg.get("index"),
                        "data": msg.get("data"),
                        "final": msg.get("final", False),
                    }))

            # ── CONTROL MESSAGES (accept / reject / cancel) ─────────────────
            elif mtype in ("accept", "reject", "cancel", "done"):
                if room_id not in rooms:
                    continue
                room = rooms[room_id]
                peer = room["receiver"] if role == "sender" else room["sender"]
                if peer:
                    await peer.send(json.dumps({"type": mtype}))
                if mtype in ("reject", "cancel", "done"):
                    log.info(f"Room {room_id} closing: {mtype}")
                    if room_id in rooms:
                        del rooms[room_id]
                    break

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        # Notify peer if we disconnect unexpectedly
        if room_id and room_id in rooms:
            room = rooms[room_id]
            peer = room["receiver"] if role == "sender" else room["sender"]
            if peer:
                try:
                    await peer.send(json.dumps({"type": "peer_disconnected"}))
                except Exception:
                    pass
            del rooms[room_id]
        log.info(f"Client {client_id} disconnected (room {room_id})")


async def main():
    log.info("NearShare relay server starting on ws://0.0.0.0:8765")
    asyncio.create_task(cleanup_rooms())
    async with websockets.serve(handler, "0.0.0.0", 8765):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
