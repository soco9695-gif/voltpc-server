import asyncio
import json
import os
from aiohttp import web, WSMsgType

clients = set()      # viewer (телефон)
pcs = {}             # name -> ws
pending = []         # ws без имени (ждут ответа бота)
bot_ws = None        # соединение бота (role=bot)

async def ws_handler(request):
    global bot_ws
    ws = web.WebSocketResponse(max_msg_size=0)
    await ws.prepare(request)
    role = request.query.get("role", "viewer")
    device = request.query.get("device")

    if role == "bot":
        bot_ws = ws
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                    except Exception:
                        continue
                    if data.get("type") == "name_reply":
                        name = data.get("name", "").strip()
                        target = data.get("pending_id")
                        for p in pending:
                            if p["id"] == target:
                                p["ws"]._device_name = name
                                await p["ws"].send_str(json.dumps({"type": "name_set", "name": name}))
                                pending.remove(p)
                                break
        finally:
            if bot_ws is ws:
                bot_ws = None
            await ws.close()
        return ws

    if role == "pc":
        if not device:
            # новое устройство без имени — сообщаем боту
            ws._device_name = None
            pending.append({"ws": ws, "id": id(ws)})
            if bot_ws is not None and not bot_ws.closed:
                await bot_ws.send_str(json.dumps({"type": "new_device", "pending_id": id(ws)}))
            try:
                async for msg in ws:
                    if msg.type == WSMsgType.TEXT:
                        # ждём ответа name_set от сервера / от бота
                        pass
            finally:
                pending[:] = [p for p in pending if p["ws"] is not ws]
                await ws.close()
            return ws

        # устройство с именем — регистрируем
        pcs[device] = ws
        try:
            async for msg in ws:
                if msg.type == WSMsgType.BINARY:
                    for c in list(clients):
                        if not c.closed:
                            try:
                                await c.send_bytes(msg.data)
                            except Exception:
                                clients.discard(c)
        finally:
            if pcs.get(device) is ws:
                del pcs[device]
            await ws.close()
        return ws

    # viewer
    clients.add(ws)
    try:
        async for _ in ws:
            pass
    finally:
        clients.discard(ws)
        await ws.close()
    return ws

async def index(request):
    return web.Response(text=HTML, content_type="text/html")

async def status(request):
    return web.json_response({name: not ws.closed for name, ws in pcs.items()})

async def command(request):
    data = await request.json()
    device = data.get("device")
    cmd = data.get("cmd")
    ws = pcs.get(device)
    if ws is None or ws.closed:
        return web.json_response({"ok": False, "error": "device not connected"})
    await ws.send_str(json.dumps({"type": "cmd", "cmd": cmd}))
    return web.json_response({"ok": True})

HTML = """<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><title>VoltPC</title>
<style>body{background:#000;margin:0;display:flex;justify-content:center;align-items:center;height:100vh;}img{max-width:100%;max-height:100vh;}</style></head>
<body><img id="screen">
<script>
const img = document.getElementById('screen');
const proto = location.protocol === 'https:' ? 'wss://' : 'ws://';
const ws = new WebSocket(proto + location.host + '/ws?role=viewer');
ws.binaryType = 'arraybuffer';
ws.onmessage = (e) => {
  const blob = new Blob([e.data], {type:'image/jpeg'});
  img.src = URL.createObjectURL(blob);
};
</script></body></html>"""

app = web.Application()
app.router.add_get("/", index)
app.router.add_get("/ws", ws_handler)
app.router.add_get("/status", status)
app.router.add_post("/command", command)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    web.run_app(app, host="0.0.0.0", port=port)
