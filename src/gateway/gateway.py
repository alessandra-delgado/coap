#!/usr/bin/env python3
"""Gateway CoAP da estufa (Raspberry Pi).

- Lê a temperatura de cada ESP32 (CoAP GET, com Observe se o ESP suportar,
  caso contrário faz polling).
- Expõe um servidor CoAP próprio:  GET /sensors  (observável, JSON).

Exemplo:
  python gateway.py \
      --sensor estufa-1=coap://192.168.1.50/temperature \
      --sensor estufa-2=coap://192.168.1.51/temperature
"""
import argparse
import asyncio
import json
import logging
import time
from collections import deque

import aiocoap
from aiocoap import resource

log = logging.getLogger("gateway")


def parse_temp(payload: bytes) -> float:
    """Aceita texto simples ("23.5") ou JSON ({"temperature": 23.5})."""
    text = payload.decode().strip()
    try:
        return float(text)
    except ValueError:
        data = json.loads(text)
        if isinstance(data, (int, float)):
            return float(data)
        for key in ("temperature", "temp", "t", "value"):
            if key in data:
                return float(data[key])
        raise ValueError(f"payload não reconhecido: {text!r}")


class Store:
    def __init__(self, history=30):
        self.history = history
        self.sensors = {}
        self.on_change = lambda: None

    def register(self, sid):
        self.sensors[sid] = {
            "temp": None, "ts": None, "online": False,
            "min": None, "max": None, "history": deque(maxlen=self.history),
        }

    def update(self, sid, temp):
        s = self.sensors[sid]
        s["temp"], s["ts"], s["online"] = temp, time.time(), True
        s["min"] = temp if s["min"] is None else min(s["min"], temp)
        s["max"] = temp if s["max"] is None else max(s["max"], temp)
        s["history"].append(round(temp, 2))
        self.on_change()

    def set_offline(self, sid):
        s = self.sensors[sid]
        if s["online"]:
            s["online"] = False
            log.warning("%s offline", sid)
            self.on_change()

    def snapshot(self):
        now = time.time()
        return {
            sid: {
                "temp": s["temp"], "online": s["online"],
                "age": None if s["ts"] is None else round(now - s["ts"], 1),
                "min": s["min"], "max": s["max"], "history": list(s["history"]),
            }
            for sid, s in self.sensors.items()
        }


class SensorsResource(resource.ObservableResource):
    def __init__(self, store):
        super().__init__()
        self.store = store
        store.on_change = self.updated_state  # notifica os observadores

    async def render_get(self, request):
        payload = json.dumps(self.store.snapshot()).encode()
        return aiocoap.Message(payload=payload, content_format=50)  # 50 = JSON


async def watch(ctx, store, sid, uri, poll_interval):
    """Mantém um sensor atualizado (Observe, com fallback para polling)."""
    async def get(**kw):
        req = ctx.request(aiocoap.Message(code=aiocoap.GET, uri=uri, **kw))
        return req, await asyncio.wait_for(req.response, timeout=5)

    while True:
        try:
            req, first = await get(observe=0)
            store.update(sid, parse_temp(first.payload))
            if first.opt.observe is not None:
                log.info("%s: a usar Observe", sid)
                async for resp in req.observation:
                    store.update(sid, parse_temp(resp.payload))
            else:
                try:
                    req.observation.cancel()
                except Exception:
                    pass
                log.info("%s: sem Observe, polling de %ss", sid, poll_interval)
                while True:
                    await asyncio.sleep(poll_interval)
                    _, resp = await get()
                    store.update(sid, parse_temp(resp.payload))
            await asyncio.sleep(1)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("%s: erro (%s: %s)", sid, type(e).__name__, e)
            store.set_offline(sid)
            await asyncio.sleep(3)


async def stale_checker(store, stale):
    while True:
        await asyncio.sleep(2)
        now = time.time()
        for sid, s in store.sensors.items():
            if s["online"] and now - s["ts"] > stale:
                store.set_offline(sid)


async def main(args):
    store = Store()
    root = resource.Site()
    root.add_resource(
        [".well-known", "core"],
        resource.WKCResource(root.get_resources_as_linkheader),
    )
    root.add_resource(["sensors"], SensorsResource(store))
    bind = (args.bind, args.port) if args.bind else None
    ctx = await aiocoap.Context.create_server_context(root, bind=bind)

    tasks = [asyncio.create_task(stale_checker(store, args.stale))]
    for item in args.sensor:
        sid, uri = item.split("=", 1)
        store.register(sid)
        tasks.append(asyncio.create_task(watch(ctx, store, sid, uri, args.poll)))
    log.info("gateway ativo em coap://0.0.0.0/sensors com %d sensores", len(args.sensor))
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sensor", action="append", required=True, metavar="ID=URI",
                    help="ex: estufa-1=coap://192.168.1.50/temperature (repetir por ESP)")
    ap.add_argument("--poll", type=float, default=3, help="intervalo de polling (s), se o ESP não suportar Observe")
    ap.add_argument("--bind", help="endereço onde escutar (por defeito todos)")
    ap.add_argument("--port", type=int, default=5683)
    ap.add_argument("--stale", type=float, default=30, help="segundos sem dados até marcar offline")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main(args))
    except KeyboardInterrupt:
        pass