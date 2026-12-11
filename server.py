#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
سرور چندنفره‌ی «THE LAST SIGNAL»
----------------------------------
این سرور همون چیزیه که index.html بازی انتظارش رو داره (آدرس /ws).
کارش فقط اینهاست:
  1) ساخت/عضویت در «اتاق» با یه کد مشترک
  2) رله‌ی presence (موقعیت، وضعیت بازیکن‌ها...) بین اعضای یک اتاق
  3) رله‌ی پیام‌های signaling وویس‌چت (WebRTC) بین دو بازیکن مشخص
هیچ منطق بازی (هیولا، فیوزها و ...) اینجا نیست؛ همه‌چیز سمت کلاینت (مرورگر/اپ) حساب می‌شه.
این سرور فقط «واسطه»ست، پس سبک و بی‌نیاز از دیتابیسه.

اجرا:
    pip install websockets
    python server.py            # پیش‌فرض روی پورت 8000 گوش می‌ده

بعد آدرس سرور (IP لپ‌تاپ یا آدرس تونل) رو توی بازی -> تنظیمات (⚙) -> «آدرس سرور» بزن.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
from dataclasses import dataclass, field
from typing import Optional

import websockets

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("server")

MAX_PLAYERS_PER_ROOM = 8  # اگه خواستی بیشتر/کمتر باشه همینو عوض کن


@dataclass
class Player:
    ws: object
    pid: str
    room: str
    presence: dict = field(default_factory=dict)


# room_code -> {player_id: Player}
rooms: dict[str, dict[str, Player]] = {}


def new_id() -> str:
    return secrets.token_hex(6)


async def send(ws, obj: dict):
    try:
        await ws.send(json.dumps(obj, ensure_ascii=False))
    except Exception:
        pass


async def broadcast(room, obj: dict, exclude_id: str | None = None):
    for pid, p in list(rooms.get(room, {}).items()):
        if pid == exclude_id:
            continue
        await send(p.ws, obj)


async def remove_player(player: Player):
    room_players = rooms.get(player.room)
    if not room_players:
        return
    room_players.pop(player.pid, None)
    if not room_players:
        rooms.pop(player.room, None)
    else:
        await broadcast(player.room, {"t": "left", "id": player.pid})
    log.info("player %s left room %s (%d left)", player.pid, player.room, len(room_players))


async def process_request(path, request_headers):
    """
    این تابع قبل از دست‌دادن (handshake) وب‌سوکت صدا زده میشه.
    (امضای این تابع توی نسخه‌ی نصب‌شده‌ی websockets==12.0 اینه:
    process_request(path, request_headers) -> Optional[(status, headers, body)])
    فقط برای درخواست‌های ساده‌ی HTTP (نه آپگرید وب‌سوکت) یه جواب 200 ساده
    برمی‌گردونیم، تا health-checkها (مثل Render/Railway) فیل نشن.
    هر خطایی رخ بده رو catch می‌کنیم و None برمی‌گردونیم تا دست‌دادن
    وب‌سوکت واقعی هیچ‌وقت به خاطر این تابع خراب نشه.
    """
    try:
        if request_headers.get("Upgrade", "").lower() == "websocket":
            return None
        body = b"OK - SIGNA relay server is running\n"
        headers = [("Content-Type", "text/plain; charset=utf-8"),
                   ("Content-Length", str(len(body)))]
        return (200, headers, body)
    except Exception:
        return None


async def handle(ws):
    player: Player | None = None
    try:
        async for raw in ws:
            try:
                m = json.loads(raw)
            except Exception:
                continue
            t = m.get("t")

            if t == "join":
                if player is not None:
                    continue  # قبلا جوین شده
                room = str(m.get("room") or "")[:64]
                mode = m.get("mode")  # "create" | "join"
                name = str(m.get("name") or "Player")[:14]
                if not room:
                    await send(ws, {"t": "err", "code": "badroom"})
                    continue

                existing = rooms.get(room)
                if mode == "create" and existing:
                    await send(ws, {"t": "err", "code": "exists"})
                    continue
                if mode == "join" and not existing:
                    await send(ws, {"t": "err", "code": "notfound"})
                    continue
                if existing and len(existing) >= MAX_PLAYERS_PER_ROOM:
                    await send(ws, {"t": "err", "code": "full"})
                    continue

                pid = new_id()
                player = Player(ws=ws, pid=pid, room=room, presence={"n": name})
                room_players = rooms.setdefault(room, {})
                peers_payload = [{"id": p.pid, "d": p.presence} for p in room_players.values()]
                room_players[pid] = player

                await send(ws, {"t": "joined", "id": pid, "peers": peers_payload})
                # به بقیه‌ی اعضای اتاق خبر بده یه عضو جدید اومد (با presence اولیه‌ش)
                await broadcast(room, {"t": "pres", "id": pid, "d": player.presence}, exclude_id=pid)
                log.info("player %s joined room %s (mode=%s, now %d players)",
                          pid, room, mode, len(room_players))

            elif t == "pres":
                if player is None:
                    continue
                d = m.get("d") or {}
                # merge سمت سرور هم انجام می‌دیم تا peer های جدید presence کامل رو ببینن
                for k, v in d.items():
                    if v is None:
                        player.presence.pop(k, None)
                    else:
                        player.presence[k] = v
                await broadcast(player.room, {"t": "pres", "id": player.pid, "d": d}, exclude_id=player.pid)

            elif t == "sig":
                if player is None:
                    continue
                to = m.get("to")
                d = m.get("d")
                room_players = rooms.get(player.room, {})
                target = room_players.get(to)
                if target:
                    await send(target.ws, {"t": "sig", "from": player.pid, "d": d})

            elif t == "leave":
                if player is not None:
                    await remove_player(player)
                    player = None

    except websockets.ConnectionClosed:
        pass
    finally:
        if player is not None:
            await remove_player(player)


async def main():
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    async with websockets.serve(handle, host, port, process_request=process_request):
        log.info("listening on ws://%s:%s/ws  (یا بدون /ws هم کار می‌کنه، فقط همین پورت کافیه)", host, port)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
