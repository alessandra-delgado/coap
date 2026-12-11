#!/usr/bin/env python3
"""ESP32 simulado para testar sem hardware: serve GET /temperature (texto)."""
import argparse
import asyncio
import random

import aiocoap
from aiocoap import resource


class Temp(resource.ObservableResource):
    def __init__(self, base):
        super().__init__()
        self.base, self.t = base, base

    async def drift(self):
        while True:
            await asyncio.sleep(2)
            self.t += random.uniform(-0.5, 0.5) + (self.base - self.t) * 0.05
            self.updated_state()

    async def render_get(self, request):
        return aiocoap.Message(payload=f"{self.t:.2f}".encode())


class TempPlain(resource.Resource):  # sem Observe
    def __init__(self, base):
        super().__init__()
        self.base, self.t = base, base

    async def render_get(self, request):
        self.t += random.uniform(-0.3, 0.3) + (self.base - self.t) * 0.05
        return aiocoap.Message(payload=f"{self.t:.2f}".encode())


async def main(a):
    res = TempPlain(a.base) if a.no_observe else Temp(a.base)
    root = resource.Site()
    root.add_resource(["temperature"], res)
    await aiocoap.Context.create_server_context(root, bind=("127.0.0.1", a.port))
    if not a.no_observe:
        asyncio.create_task(res.drift())
    await asyncio.Event().wait()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=5690)
    ap.add_argument("--base", type=float, default=24)
    ap.add_argument("--no-observe", action="store_true")
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass