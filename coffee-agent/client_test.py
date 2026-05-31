"""Headless driver: runs one customer visit and prints every event."""
import asyncio, json, sys
import websockets


async def main(cmd="customer"):
    uri = "ws://localhost:8000/ws"
    async with websockets.connect(uri) as ws:
        await ws.send(json.dumps({"type": "run", "command": cmd}))
        step = 0
        while True:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=70)
            except asyncio.TimeoutError:
                print("(client timeout)"); break
            evt = json.loads(raw)
            step += 1
            loc = f"@{evt['location']}" if evt.get("location") else ""
            txt = f" — {evt['text']}" if evt.get("text") else ""
            extra = f"  {evt.get('extra')}" if evt.get("extra") else ""
            print(f"{step:02d}. [{evt['character']:8s}] {evt['action']:9s} {loc:10s}{txt}{extra}")

            if evt["action"] == "wait_approval":
                await asyncio.sleep(0.2)
                await ws.send(json.dumps({"type":"approval","event_id":evt["event_id"],"approved":True}))
                print("    -> approval=True")
            elif evt["action"] == "despawn":
                print("=== customer left ==="); break
            elif evt["action"] == "done":
                print("=== DONE ==="); break
            elif evt.get("requires_ack"):
                if evt["action"] == "move":
                    await asyncio.sleep(0.3)
                await ws.send(json.dumps({"type":"ack","event_id":evt["event_id"]}))


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "customer"))
