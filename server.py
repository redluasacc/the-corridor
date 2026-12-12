"""THE CORRIDOR relay server.

Standard-library only. It forwards game messages between players in the same
room and nothing else, so it is never the cause of gameplay lag.

Run:  python server.py
"""

import asyncio
import base64
import hashlib
import json
import os
import struct
import sys
import time
import secrets

PORT = int(os.environ.get("PORT", "8765"))
HOST = os.environ.get("HOST", "0.0.0.0")
TUNNEL_FILE = os.environ.get("TUNNEL_URL_FILE", "tunnel_url.txt")
# Player money, upgrades and progress are kept here, next to this file.
SAVE_FILE = os.environ.get("SAVE_FILE", "player_data.json")

MAGIC = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# room code -> {writer: peer id}
rooms = {}
# writer -> info
conns = {}
# peer id -> writer (O(1) routing)
by_id = {}
# player key -> {"data": {...}, "ts": unix time}
saves = {}

stats = {"in": 0, "out": 0, "bytes_in": 0, "bytes_out": 0, "peak": 0}
STARTED = time.time()


# ------------------------------------------------------- player data

def load_saves():
    global saves
    try:
        with open(SAVE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            saves = data
    except Exception:
        saves = {}


def write_saves():
    tmp = SAVE_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(saves, f, separators=(",", ":"))
        os.replace(tmp, SAVE_FILE)
    except Exception as e:
        log(f"save failed: {e}")


def save_key(raw):
    return "".join(ch for ch in str(raw or "").strip()[:64]
                   if ch.isalnum() or ch in "-_")

IS_TTY = sys.stdout.isatty()


def log(msg):
    if not IS_TTY:
        print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ---------------------------------------------------------------- ui

def _tunnel_url():
    try:
        with open(TUNNEL_FILE, "r") as f:
            return f.read().strip() or "-"
    except Exception:
        return "-"


def _lobby_text():
    parts = []
    for code in sorted(rooms.keys()):
        players = len(rooms.get(code, {}))
        if players <= 0:
            continue
        host = any(conns.get(w, {}).get("isHost") for w in rooms[code])
        parts.append(f"[{code}{'*' if host else ''}:{players}]")
    return " ".join(parts) if parts else "none"


def draw():
    """Redraw the terminal. Called once a second and on every change."""
    if not IS_TTY:
        return
    up = int(time.time() - STARTED)
    lines = []
    lines.append("LOCALHOST.RUN SERVER IS RUNNING!")
    lines.append(f"server: {HOST}:{PORT}")
    lines.append(f"tunnel: {_tunnel_url()}")
    lines.append(f"lobbys: {_lobby_text()}")
    lines.append("")
    lines.append(f"players: {len(conns)}   rooms: {len(rooms)}   saves: {len(saves)}")
    lines.append(f"messages: {stats['in']} in / {stats['out']} out")
    lines.append(f"data: {stats['bytes_in'] // 1024} KB in / {stats['bytes_out'] // 1024} KB out")
    lines.append(f"uptime: {up // 3600:02d}:{(up // 60) % 60:02d}:{up % 60:02d}")
    lines.append("")
    lines.append("Ctrl+C to stop.  * = room has the host.")
    out = "\033[2J\033[H" + "\n".join(lines) + "\n"
    try:
        sys.stdout.write(out)
        sys.stdout.flush()
    except Exception:
        pass


async def ui_loop():
    while True:
        await asyncio.sleep(1.0)
        draw()


# ------------------------------------------------------------ websocket

async def ws_handshake(reader, writer):
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(4096)
        if not chunk:
            return None
        data += chunk
        if len(data) > 65536:
            return None
    header, _ = data.split(b"\r\n\r\n", 1)
    lines = header.decode("utf-8", "replace").split("\r\n")
    request_line = lines[0]
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    if "upgrade" not in headers.get("connection", "").lower() or headers.get("upgrade", "").lower() != "websocket":
        writer.write(b"HTTP/1.1 400 Bad Request\r\n\r\n")
        await writer.drain()
        return None
    key = headers.get("sec-websocket-key", "")
    accept = base64.b64encode(hashlib.sha1((key + MAGIC).encode()).digest()).decode()
    writer.write((
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
    ).encode())
    await writer.drain()
    path = request_line.split(" ")[1] if " " in request_line else "/"
    return path


async def read_frame(reader):
    try:
        b1 = await reader.readexactly(1)
        b2 = await reader.readexactly(1)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    opcode = b1[0] & 0x0F
    masked = (b2[0] & 0x80) != 0
    length = b2[0] & 0x7F
    try:
        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]
        mask = await reader.readexactly(4) if masked else None
        payload = await reader.readexactly(length) if length else b""
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    if mask:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return opcode, payload


def encode_frame(text):
    data = text.encode("utf-8")
    n = len(data)
    if n < 126:
        header = bytes([0x81, n])
    elif n < 65536:
        header = bytes([0x81, 126]) + struct.pack("!H", n)
    else:
        header = bytes([0x81, 127]) + struct.pack("!Q", n)
    return header + data


async def safe_drain(w):
    try:
        await w.drain()
    except Exception:
        pass


async def drain_all(targets):
    await asyncio.gather(*[safe_drain(w) for w in targets], return_exceptions=True)


async def broadcast(room, msg, exclude=None):
    frame = encode_frame(json.dumps(msg, separators=(",", ":")))
    targets = [w for w in list(rooms.get(room, {})) if w is not exclude and w in conns]
    for w in targets:
        try:
            w.write(frame)
        except Exception:
            pass
    stats["out"] += len(targets)
    stats["bytes_out"] += len(frame) * len(targets)
    if targets:
        # Never wait for a slow player before handling the next message.
        try:
            asyncio.create_task(drain_all(targets))
        except RuntimeError:
            pass


# ------------------------------------------------------------- handler

async def handle_conn(reader, writer):
    path = await ws_handshake(reader, writer)
    if path is None:
        writer.close()
        return

    room = None
    is_host = False
    if "?" in path:
        for part in path.split("?", 1)[1].split("&"):
            if part.startswith("room="):
                room = part[5:]
            elif part.startswith("host="):
                is_host = part[5:] in ("1", "true", "yes")
    if room is None:
        p = path.strip("/")
        room = p[5:] if p.startswith("room/") else (p or "default")
    room = (room or "default").strip()[:32]

    try:
        writer.transport.set_nodelay(True)
        writer.transport.set_write_buffer_limits(high=1 << 16)
    except Exception:
        pass

    cid = secrets.token_hex(4)
    conns[writer] = {"room": room, "id": cid, "isHost": is_host}
    by_id[cid] = writer
    rooms.setdefault(room, {})[writer] = cid
    log(f"connect {cid} room={room} peers={len(rooms[room])}")
    draw()

    existing = [{"id": conns[w]["id"], "isHost": conns[w]["isHost"]}
                for w in rooms[room] if w is not writer]
    writer.write(encode_frame(json.dumps({"t": "joined", "id": cid, "peers": existing}, separators=(",", ":"))))
    await writer.drain()

    try:
        while True:
            res = await read_frame(reader)
            if res is None:
                break
            opcode, payload = res
            if opcode == 0x8:
                break
            if opcode == 0x9:
                writer.write(bytes([0x8A, len(payload)]) + payload)
                await writer.drain()
                continue
            if opcode not in (0x1, 0x2):
                continue

            stats["in"] += 1
            stats["bytes_in"] += len(payload)
            try:
                msg = json.loads(payload.decode("utf-8"))
            except Exception:
                continue

            info = conns.get(writer)
            if not info:
                break
            room = info["room"]
            cid = info["id"]

            kind = msg.get("t")

            # Ping: answer at once, never broadcast. The client shows the time.
            if kind == "ping":
                writer.write(encode_frame(json.dumps({"t": "pong", "c": msg.get("c")}, separators=(",", ":"))))
                stats["bytes_out"] += 20
                await safe_drain(writer)
                continue

            # A phone keeps every player's money and progress.
            if kind == "save":
                key = save_key(msg.get("key"))
                data = msg.get("data")
                if key and isinstance(data, dict):
                    saves[key] = {"data": data, "ts": int(time.time())}
                    write_saves()
                    writer.write(encode_frame(json.dumps({"t": "saved", "key": key}, separators=(",", ":"))))
                    await safe_drain(writer)
                continue

            if kind == "load":
                key = save_key(msg.get("key"))
                entry = saves.get(key) or {}
                payload = {"t": "saveData", "key": key, "exists": bool(entry),
                           "data": entry.get("data") or {}}
                writer.write(encode_frame(json.dumps(payload, separators=(",", ":"))))
                await safe_drain(writer)
                continue

            # Host may remove a player. Close that socket; the room gets peerLeave.
            if kind == "kick":
                if info.get("isHost"):
                    target_id = str(msg.get("id") or "")
                    tw = by_id.get(target_id)
                    if tw is not None and tw is not writer and conns.get(tw, {}).get("room") == room:
                        log(f"kick {target_id} room={room}")
                        try:
                            tw.write(bytes([0x88, 0x02]) + struct.pack("!H", 4001))
                            asyncio.create_task(safe_drain(tw))
                            tw.close()
                        except Exception:
                            pass
                await asyncio.sleep(0)
                continue

            if kind == "join":
                if msg.get("isHost"):
                    info["isHost"] = True
                draw()
                await broadcast(room, {"t": "peerJoin", "from": cid, "id": cid,
                                       "isHost": bool(msg.get("isHost"))}, exclude=writer)
                continue

            target = msg.pop("to", None)
            msg["from"] = cid
            dest = by_id.get(target) if target else None
            if dest is not None and dest in conns and conns[dest]["room"] == room:
                try:
                    data = encode_frame(json.dumps(msg, separators=(",", ":")))
                    dest.write(data)
                    stats["out"] += 1
                    stats["bytes_out"] += len(data)
                    await safe_drain(dest)
                except Exception:
                    pass
            else:
                await broadcast(room, msg, exclude=writer)
    except Exception as e:
        log(f"conn error: {e}")
    finally:
        info = conns.pop(writer, None)
        if info:
            room = info["room"]
            cid = info["id"]
            by_id.pop(cid, None)
            log(f"disconnect {cid} room={room}")
            r = rooms.get(room)
            if r and writer in r:
                del r[writer]
            if r is not None and not r:
                rooms.pop(room, None)
            await broadcast(room, {"t": "peerLeave", "from": cid, "id": cid})
            draw()
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    load_saves()
    server = await asyncio.start_server(handle_conn, HOST, PORT, limit=1 << 20)
    draw()
    asyncio.create_task(ui_loop())
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nstopped.")
