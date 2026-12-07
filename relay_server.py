import asyncio
import json
import os
from typing import Dict, Set

import websockets
from websockets.server import ServerConnection


ROOMS: Dict[str, Set[ServerConnection]] = {}
LOCK = asyncio.Lock()


async def handler(ws: ServerConnection) -> None:
    joined_room: str | None = None
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(data, dict):
                continue

            room = str(data.get("room") or "").strip().upper()
            if not room:
                continue

            async with LOCK:
                if joined_room and joined_room != room and joined_room in ROOMS:
                    ROOMS[joined_room].discard(ws)
                joined_room = room
                ROOMS.setdefault(room, set()).add(ws)
                peers = [peer for peer in ROOMS[room] if peer is not ws]

            for peer in peers:
                try:
                    await peer.send(raw)
                except Exception:
                    pass
    finally:
        if joined_room:
            async with LOCK:
                if joined_room in ROOMS:
                    ROOMS[joined_room].discard(ws)
                    if not ROOMS[joined_room]:
                        ROOMS.pop(joined_room, None)


async def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    async with websockets.serve(handler, "0.0.0.0", port, ping_interval=20, ping_timeout=20):
        print(f"Room relay listening on 0.0.0.0:{port}", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
