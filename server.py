import asyncio
import json
import hashlib
import base64
import struct
import os
import time

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

PORT = int(os.environ.get("PORT", "8765"))
HOST = os.environ.get("HOST", "0.0.0.0")

# roomCode -> {ws: id}
rooms = {}
# ws -> {room, id, isHost}
conns = {}


def make_id():
    import secrets
    return secrets.token_hex(8)


async def ws_handshake(reader, writer):
    # read http request headers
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
    accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
    resp = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Accept: %s\r\n\r\n" % accept
    )
    writer.write(resp.encode())
    await writer.drain()
    # extract path
    path = request_line.split(" ")[1] if " " in request_line else "/"
    return path


async def read_frame(reader):
    # returns (opcode, payload_bytes) or None on close/error
    try:
        b1 = await reader.readexactly(1)
        b2 = await reader.readexactly(1)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    fin_opcode = b1[0]
    opcode = fin_opcode & 0x0F
    masked = (b2[0] & 0x80) != 0
    length = b2[0] & 0x7F
    if length == 126:
        ext = await reader.readexactly(2)
        length = struct.unpack("!H", ext)[0]
    elif length == 127:
        ext = await reader.readexactly(8)
        length = struct.unpack("!Q", ext)[0]
    if masked:
        mask = await reader.readexactly(4)
    else:
        mask = None
    payload = await reader.readexactly(length) if length else b""
    if masked and mask:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return opcode, payload


def encode_text_frame(text):
    data = text.encode("utf-8")
    if len(data) < 126:
        header = bytes([0x81, len(data)])
    elif len(data) < 65536:
        header = bytes([0x81, 126]) + struct.pack("!H", len(data))
    else:
        header = bytes([0x81, 127]) + struct.pack("!Q", len(data))
    return header + data


async def send_frame(writer, text):
    writer.write(encode_text_frame(text))
    await writer.drain()


async def send_json(writer, obj):
    writer.write(encode_text_frame(json.dumps(obj, separators=(",", ":"))))
    await writer.drain()


async def _drain_targets(targets):
    await asyncio.gather(*[safe_drain(w) for w in targets], return_exceptions=True)


async def broadcast_room(room, obj, exclude=None):
    frame = encode_text_frame(json.dumps(obj, separators=(",", ":")))
    targets = [w for w in list(rooms.get(room, {}).keys()) if w is not exclude and w in conns]
    for w in targets:
        try:
            w.write(frame)
        except Exception:
            pass
    # Do not await drains here: awaiting a slow client blocks the sender's
    # message loop and causes large lag/backlog. Drain in the background.
    if targets:
        try:
            asyncio.create_task(_drain_targets(targets))
        except RuntimeError:
            pass


async def safe_drain(w):
    try:
        await w.drain()
    except Exception:
        pass


async def handle_conn(reader, writer):
    path = await ws_handshake(reader, writer)
    if path is None:
        writer.close()
        return
    # parse room from path /?room=CODE or /room/CODE
    room = None
    is_host = False
    if "?" in path:
        qs = path.split("?", 1)[1]
        for part in qs.split("&"):
            if part.startswith("room="):
                room = part[5:]
            elif part.startswith("host="):
                is_host = part[5:] in ("1", "true", "yes")
    if room is None:
        # path /room/CODE
        p = path.strip("/")
        if p.startswith("room/"):
            room = p[5:]
        elif p:
            room = p
    if not room:
        room = "default"
    room = room.strip()[:32]

    try:
        writer.transport.set_nodelay(True)
    except Exception:
        pass
    cid = make_id()
    conns[writer] = {"room": room, "id": cid, "isHost": is_host}
    rooms.setdefault(room, {})[writer] = cid
    log(f"connect {cid} room={room} peers={len(rooms[room])}")

    # notify existing peers to new client
    existing = [{"id": conns[w]["id"], "isHost": conns[w]["isHost"]} for w in rooms[room] if w is not writer]
    await send_json(writer, {"t": "joined", "id": cid, "peers": existing})

    try:
        while True:
            res = await read_frame(reader)
            if res is None:
                break
            opcode, payload = res
            if opcode == 0x8:  # close
                break
            if opcode == 0x9:  # ping
                writer.write(bytes([0x8A, len(payload)]) + payload)
                await writer.drain()
                continue
            if opcode not in (0x1, 0x2):
                continue
            try:
                msg = json.loads(payload.decode("utf-8"))
            except Exception:
                continue
            info = conns.get(writer)
            if not info:
                break
            room = info["room"]
            cid = info["id"]

            # handle join message to set host flag / name
            if msg.get("t") == "join":
                if msg.get("isHost"):
                    info["isHost"] = True
                log(f"join {cid} room={room} isHost={bool(msg.get('isHost'))}")
                await broadcast_room(room, {"t": "peerJoin", "from": cid, "id": cid, "isHost": bool(msg.get("isHost"))}, exclude=writer)
                continue

            # routing: if msg has 'to', send only to that peer; else broadcast to room (excluding sender)
            target = msg.pop("to", None)
            msg["from"] = cid
            if target:
                # find writer for target id
                dest = None
                for w, i in rooms.get(room, {}).items():
                    if i == target:
                        dest = w
                        break
                if dest is not None:
                    try:
                        await send_json(dest, msg)
                    except Exception:
                        pass
            else:
                await broadcast_room(room, msg, exclude=writer)
    except Exception as e:
        log(f"conn error: {e}")
    finally:
        info = conns.pop(writer, None)
        if info:
            room = info["room"]
            cid = info["id"]
            log(f"disconnect {cid} room={room}")
            if room in rooms and writer in rooms[room]:
                del rooms[room][writer]
            if not rooms.get(room):
                del rooms[room]
            await broadcast_room(room, {"t": "peerLeave", "from": cid, "id": cid})
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    server = await asyncio.start_server(handle_conn, HOST, PORT, limit=1 << 20)
    log(f"THE CORRIDOR relay server listening on {HOST}:{PORT}")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
