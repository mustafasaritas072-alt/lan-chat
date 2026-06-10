from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
import json
from datetime import datetime
import os

app = FastAPI()

# Oda yönetimi
# { oda_adı: [ {ws, username} ] }
rooms: dict[str, list[dict]] = {}


def now():
    return datetime.now().strftime("%H:%M")


async def broadcast(room: str, message: dict, exclude: WebSocket = None):
    payload = json.dumps(message)
    for client in list(rooms.get(room, [])):
        if client["ws"] == exclude:
            continue
        try:
            await client["ws"].send_text(payload)
        except Exception:
            pass


@app.get("/")
async def root():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    username = None
    room = None

    try:
        await ws.send_text(json.dumps({"type": "welcome"}))

        while True:
            data = json.loads(await ws.receive_text())
            t = data.get("type")

            # Kullanıcı adı
            if t == "set_username":
                name = data.get("username", "").strip()
                if not name:
                    await ws.send_text(json.dumps({"type": "error", "msg": "Geçersiz kullanıcı adı."}))
                    continue
                taken = any(
                    c["username"] == name
                    for clients in rooms.values()
                    for c in clients
                )
                if taken:
                    await ws.send_text(json.dumps({"type": "error", "msg": f"'{name}' zaten kullanılıyor."}))
                    continue
                username = name
                await ws.send_text(json.dumps({"type": "username_ok", "username": username}))

            # Oda listesi
            elif t == "list_rooms":
                room_list = {r: len(c) for r, c in rooms.items()}
                await ws.send_text(json.dumps({"type": "room_list", "rooms": room_list}))

            # Odaya katıl / oluştur
            elif t == "join_room":
                if not username:
                    await ws.send_text(json.dumps({"type": "error", "msg": "Önce kullanıcı adı girin."}))
                    continue
                new_room = data.get("room", "").strip()
                if not new_room:
                    continue

                # Eski odadan çık
                if room:
                    rooms[room] = [c for c in rooms[room] if c["ws"] != ws]
                    await broadcast(room, {"type": "system", "msg": f"{username} odadan ayrıldı.", "room": room, "time": now()})

                # Yeni odaya gir
                if new_room not in rooms:
                    rooms[new_room] = []
                rooms[new_room].append({"ws": ws, "username": username})
                room = new_room

                # Odadaki kullanıcı listesi
                members = [c["username"] for c in rooms[room]]
                await ws.send_text(json.dumps({"type": "joined", "room": room, "members": members}))
                await broadcast(room, {
                    "type": "system",
                    "msg": f"{username} odaya katıldı.",
                    "room": room,
                    "time": now(),
                    "members": members
                }, exclude=ws)

            # Mesaj
            elif t == "message":
                if not room or not username:
                    continue
                text = data.get("text", "").strip()
                if not text:
                    continue
                payload = {"type": "message", "username": username, "text": text, "room": room, "time": now()}
                await broadcast(room, payload)

            # Odadan ayrıl
            elif t == "leave_room":
                if room:
                    rooms[room] = [c for c in rooms[room] if c["ws"] != ws]
                    await broadcast(room, {"type": "system", "msg": f"{username} odadan ayrıldı.", "room": room, "time": now()})
                    old = room
                    room = None
                    await ws.send_text(json.dumps({"type": "left", "room": old}))

    except WebSocketDisconnect:
        pass
    except Exception as e:
        pass
    finally:
        if room and username:
            rooms[room] = [c for c in rooms.get(room, []) if c["ws"] != ws]
            await broadcast(room, {"type": "system", "msg": f"{username} bağlantıyı kesti.", "room": room, "time": now()})
