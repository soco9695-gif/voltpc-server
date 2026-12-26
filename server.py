import asyncio
from aiohttp import web, WSMsgType

clients = set()
pc = None

async def ws_handler(request):
    global pc
    ws = web.WebSocketResponse(max_msg_size=0)
    await ws.prepare(request)
    role = request.query.get("role", "viewer")
    if role == "pc":
        pc = ws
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
            if pc is ws:
                pc = None
            await ws.close()
    else:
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

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=8080)