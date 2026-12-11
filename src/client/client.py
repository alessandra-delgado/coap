#!/usr/bin/env python3
"""Cliente CLI da estufa: observa o gateway via CoAP e mostra um dashboard com páginas.

  python client.py --gateway 192.168.1.10
  python client.py --demo            # sem rede, dados simulados

Teclas:  1-4 ou Tab = páginas · ←/→ = sensor (gráficos) · w = janela · r = leituras · q = sair
"""
import argparse
import asyncio
import json
import math
import os
import random
import sys
import time
from collections import deque

from rich import box
from rich.align import Align
from rich.columns import Columns
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.spinner import Spinner
from rich.table import Table
from rich.text import Text

ZONE_COLOR = {"frio": "cyan", "ideal": "green", "quente": "red", "offline": "grey50"}
ZONE_LABEL = {"frio": "FRIO", "ideal": "IDEAL", "quente": "QUENTE", "offline": "SEM SINAL"}
GAUGE_MIN, GAUGE_MAX = 0.0, 45.0
SPINNER = Spinner("dots", style="green")
PAGES = ["Início", "Histórico", "Eventos", "Gráficos"]
WINDOWS = [("5 min", 300), ("30 min", 1800), ("2 h", 7200), ("tudo", None)]
BLOCKS = " ▁▂▃▄▅▆▇█"

DIGITS = {
    "0": (" _ ", "| |", "|_|"), "1": ("   ", "  |", "  |"),
    "2": (" _ ", " _|", "|_ "), "3": (" _ ", " _|", " _|"),
    "4": ("   ", "|_|", "  |"), "5": (" _ ", "|_ ", " _|"),
    "6": (" _ ", "|_ ", "|_|"), "7": (" _ ", "  |", "  |"),
    "8": (" _ ", "|_|", "|_|"), "9": (" _ ", "|_|", " _|"),
    ".": ("  ", "  ", " ."), "-": ("   ", " _ ", "   "),
    " ": ("   ", "   ", "   "), "C": ("°C ", "   ", "   "),
}

GREENHOUSE = [
    r"     .-----------------------.     ",
    r"    /      |     |     |      \    ",
    r"   /       |     |     |       \   ",
    r"  /________|_____|_____|________\  ",
    r"  |  ✿     | \|/ | \|/ |     ✿  |  ",
    r"  |________|_____|_____|________|  ",
    r"===================================",
]


def fmt_ts(ts, seconds=True):
    if ts is None:
        return "—"
    lt = time.localtime(ts)
    if time.strftime("%Y%m%d", lt) == time.strftime("%Y%m%d"):
        return time.strftime("%H:%M:%S" if seconds else "%H:%M", lt)
    return time.strftime("%d/%m %H:%M", lt)


# ───────────────────────── estado ─────────────────────────
class State:
    def __init__(self, lo, hi):
        self.lo, self.hi = lo, hi
        self.sensors = {}
        self.series = {}                    # sid -> list[(ts, temp)]
        self.link = "a ligar"
        self.events = deque(maxlen=2000)    # (hora, tipo, msg, estilo), mais recente primeiro
        self.log("cliente iniciado", "sys", "grey62")

    def zone(self, t):
        if t is None:
            return "offline"
        return "frio" if t < self.lo else "quente" if t > self.hi else "ideal"

    def log(self, msg, kind="alert", style="white"):
        self.events.appendleft((time.strftime("%H:%M:%S"), kind, msg, style))

    def set_link(self, link):
        if link != self.link:
            self.link = link
            self.log(f"gateway: {link}", "sys", {"ligado": "green", "sem ligação": "red"}.get(link, "yellow"))

    def merge_history(self, sid, pts):
        pts = [tuple(p) for p in pts]
        extra = [p for p in self.series.get(sid, []) if pts and p[0] > pts[-1][0]]
        self.series[sid] = pts + extra

    def apply(self, data):
        now = time.time()
        for sid, s in data.items():
            old = self.sensors.get(sid)
            s["received_at"] = now
            z_new = self.zone(s["temp"] if s["online"] else None)
            z_old = self.zone(old["temp"] if old and old["online"] else None) if old else None
            if old is None:
                self.log(f"{sid}: detetado ({ZONE_LABEL[z_new].lower()})", "alert", "grey62")
            elif z_new != z_old:
                style = "red" if z_new in ("quente", "offline") else "cyan" if z_new == "frio" else "green"
                self.log(f"{sid}: {ZONE_LABEL[z_old].lower()} → {ZONE_LABEL[z_new].lower()}", "alert", style)
            self.sensors[sid] = s
            if s["online"] and s.get("ts") is not None:
                ser = self.series.setdefault(sid, [])
                if not ser or ser[-1][0] < s["ts"]:
                    ser.append((s["ts"], s["temp"]))
                    del ser[:-5000]
                    self.log(f"{sid}  {s['temp']:.1f}°C", "reading", "grey62")


# ───────────────────────── teclado ─────────────────────────
SEQ = {"\x1b[C": "right", "\x1b[D": "left", "\x1b[A": "up", "\x1b[B": "down", "\x1b[Z": "btab", "\t": "tab"}


class Keys:
    """Lê teclas sem Enter (Linux/macOS)."""

    def __init__(self):
        self.queue = deque()
        self.fd = None

    def __enter__(self):
        try:
            import termios
            import tty
            if sys.stdin.isatty():
                self.fd = sys.stdin.fileno()
                self.old = termios.tcgetattr(self.fd)
                tty.setcbreak(self.fd)
                asyncio.get_running_loop().add_reader(self.fd, self._read)
        except ImportError:
            pass  # Windows: sem teclado (usar WSL)
        return self

    def _read(self):
        s = os.read(self.fd, 32).decode(errors="ignore")
        i = 0
        while i < len(s):
            for seq, name in SEQ.items():
                if s.startswith(seq, i):
                    self.queue.append(name)
                    i += len(seq)
                    break
            else:
                self.queue.append(s[i])
                i += 1

    def __exit__(self, *exc):
        if self.fd is not None:
            import termios
            asyncio.get_running_loop().remove_reader(self.fd)
            termios.tcsetattr(self.fd, termios.TCSADRAIN, self.old)


class UI:
    def __init__(self):
        self.page, self.sel, self.win, self.readings = 0, 0, 1, True

    def key(self, k):
        """Devolve True para sair."""
        if k in ("1", "2", "3", "4"):
            self.page = int(k) - 1
        elif k == "tab":
            self.page = (self.page + 1) % len(PAGES)
        elif k == "btab":
            self.page = (self.page - 1) % len(PAGES)
        elif k in ("right", "l"):
            self.sel += 1
        elif k in ("left", "h"):
            self.sel -= 1
        elif k == "w":
            self.win = (self.win + 1) % len(WINDOWS)
        elif k == "r":
            self.readings = not self.readings
        elif k in ("q", "Q"):
            return True
        return False


# ───────────────────────── rede ─────────────────────────
async def fetch_history(ctx, hist_uri, state, sids):
    import aiocoap
    for sid in sids:
        try:
            req = ctx.request(aiocoap.Message(code=aiocoap.GET, uri=f"{hist_uri}?id={sid}&n=300"))
            r = await asyncio.wait_for(req.response, 10)
            state.merge_history(sid, json.loads(r.payload))
        except Exception:
            state.log(f"{sid}: histórico indisponível", "sys", "yellow")


async def connect_loop(state, uri):
    import aiocoap
    hist_uri = uri.rsplit("/", 1)[0] + "/history"
    ctx = await aiocoap.Context.create_client_context()
    hist_task = None
    while True:
        try:
            state.set_link("a ligar")
            req = ctx.request(aiocoap.Message(code=aiocoap.GET, uri=uri, observe=0))
            first = await asyncio.wait_for(req.response, 5)
            data = json.loads(first.payload)
            state.set_link("ligado")
            state.apply(data)
            hist_task = asyncio.create_task(fetch_history(ctx, hist_uri, state, list(data)))
            async for r in req.observation:
                state.apply(json.loads(r.payload))
            raise ConnectionError("observação terminada")
        except asyncio.CancelledError:
            if hist_task:
                hist_task.cancel()
            raise
        except Exception:
            state.set_link("sem ligação")
            await asyncio.sleep(2)


async def demo_loop(state):
    names = {"estufa-1": (24.0, 5.0), "estufa-2": (17.0, 4.0)}
    now = time.time()
    temp = {k: v[0] for k, v in names.items()}
    stats = {k: {"min": 99, "min_ts": None, "max": -99, "max_ts": None} for k in names}

    def step(k, t):
        base, amp = names[k]
        target = base + amp * math.sin(t / 900 + len(k) + hash(k) % 5)
        temp[k] += (target - temp[k]) * 0.05 + random.uniform(-0.25, 0.25)
        st = stats[k]
        if temp[k] < st["min"]:
            st["min"], st["min_ts"] = temp[k], t
        if temp[k] > st["max"]:
            st["max"], st["max_ts"] = temp[k], t

    for k in names:  # histórico simulado: últimas 2 h
        pts = []
        for i in range(240):
            t = now - 7200 + i * 30
            step(k, t)
            pts.append((round(t, 3), round(temp[k], 2)))
        state.merge_history(k, pts)
    state.set_link("ligado")
    t = now
    while True:
        data = {}
        t = time.time()
        for k in names:
            step(k, t + random.random())  # no live, tempo corre depressa
            st = stats[k]
            data[k] = {"temp": temp[k], "online": True, "ts": round(t, 3), "age": 0,
                       "min": st["min"], "min_ts": st["min_ts"], "max": st["max"], "max_ts": st["max_ts"]}
        state.apply(data)
        await asyncio.sleep(1.5)


# ───────────────────────── elementos visuais ─────────────────────────
def big(temp, style):
    s = f"{temp:.1f}C" if temp is not None else "--.-C"
    rows = ["", "", ""]
    for ch in s:
        g = DIGITS.get(ch, DIGITS[" "])
        for i in range(3):
            rows[i] += g[i] + " "
    return Text("\n".join(rows), style=f"bold {style}")


def gauge(temp, st, width=28):
    t = Text()
    for i in range(width):
        cell = GAUGE_MIN + (i + 0.5) / width * (GAUGE_MAX - GAUGE_MIN)
        color = ZONE_COLOR[st.zone(cell)]
        if temp is not None and cell <= temp:
            t.append("█", style=color)
        else:
            t.append("░", style=f"dim {color}")
    return t


def plant(zone, tick):
    W = 11

    def row(s, dx=0):
        return (" " * ((W - len(s)) // 2 + dx) + s).ljust(W)

    alt = (tick // 4) % 2
    if zone == "ideal":
        sway = (0, 1, 0, -1)[(tick // 3) % 4]
        rows = [row(("· ✦ ·", "✦ · ✦")[alt]), row(r"\ | /", sway), row(r"\|/", sway), row("|"), row("[=====]")]
    elif zone == "quente":
        rows = [row(("~ ~ ~", " ~ ~ ~")[alt]), row(r"\_\|/_/"), row("|"), row("|"), row("[=====]")]
    elif zone == "frio":
        rows = [row(("* . *", ". * .")[alt]), row(r"\ | /"), row(r"\|/"), row("|"), row("[=====]")]
    else:
        rows = [row(""), row("?"), row(""), row("|"), row("[=====]")]
    return "\n".join(rows)


def banner(tick, width):
    """Estufa em ASCII com uma nuvem a passar."""
    cloud = "_(    )_"
    span = width + len(cloud)
    x = (tick // 2) % span - len(cloud)
    sky = [" "] * width
    for i, ch in enumerate(cloud):
        if 0 <= x + i < width:
            sky[x + i] = ch
    art = Text("".join(sky) + "\n", style="grey62")
    for i, line in enumerate(GREENHOUSE):
        art.append(line.center(width) + ("\n" if i < len(GREENHOUSE) - 1 else ""), style="green" if i < 6 else "dark_green")
    return art


# ───────────────────────── páginas ─────────────────────────
def waiting(msg="à espera de dados do gateway…"):
    return Align.center(Text(msg, style="grey62"), vertical="middle", height=8)


def page_home(st, ui, tick, size):
    panels = []
    for sid, s in sorted(st.sensors.items()):
        online = s["online"] and s["temp"] is not None
        temp = s["temp"] if online else None
        z = st.zone(temp)
        color = ZONE_COLOR[z]
        age = None if s.get("age") is None else s["age"] + time.time() - s["received_at"]
        fresh = online and (time.time() - s["received_at"]) < 0.7
        info = Text(ZONE_LABEL[z], style=f"bold {color}", justify="center")
        if age is not None:
            info.append(f"\nhá {age:.0f}s", style="grey50")
        body = Group(
            Align.center(Text(plant(z, tick), style=color)),
            Align.center(big(temp, color)),
            Text(""),
            Align.center(gauge(temp, st)),
            Text(""),
            Align.center(info),
        )
        dot = "●" if (online and (tick // 5) % 2 == 0) else "○"
        panels.append(Panel(body, title=Text.assemble((f" {dot} ", color), (sid, "bold"), " "),
                            border_style="bold white" if fresh else color, box=box.ROUNDED, padding=(1, 2)))
    middle = Columns(panels, equal=True, expand=True) if panels else waiting()
    parts = []
    if size.height >= 34:
        parts.append(Align.center(banner(tick, min(60, size.width - 4))))
    parts.append(middle)
    return Group(*parts)


def page_history(st, ui, tick, size):
    ids = sorted(st.sensors)
    if not ids:
        return waiting()
    tbl = Table(box=box.SIMPLE_HEAD, expand=True, header_style="bold green")
    for col, j in (("Sensor", "left"), ("Agora", "right"), ("Máx", "right"), ("Quando", "left"),
                   ("Mín", "right"), ("Quando", "left"), ("Média", "right"), ("Dados desde", "left")):
        tbl.add_column(col, justify=j)
    for sid in ids:
        s = st.sensors[sid]
        pts = st.series.get(sid, [])
        avg = sum(v for _, v in pts) / len(pts) if pts else None
        t = s["temp"] if s["online"] else None
        z = ZONE_COLOR[st.zone(t)]
        f = lambda v: "—" if v is None else f"{v:.1f}°C"
        tbl.add_row(Text(sid, style="bold"), Text(f(t), style=z),
                    Text(f(s.get("max")), style="red"), fmt_ts(s.get("max_ts")),
                    Text(f(s.get("min")), style="cyan"), fmt_ts(s.get("min_ts")),
                    f(avg), fmt_ts(pts[0][0] if pts else None))

    rows = max(3, size.height - (6 + len(ids) + 4 + 4 + 2))
    tables = []
    for sid in ids:
        pts = st.series.get(sid, [])
        t = Table(box=box.SIMPLE_HEAD, expand=True, header_style="bold green", title=sid, title_style="bold")
        t.add_column("Hora")
        t.add_column("°C", justify="right")
        t.add_column("Δ", justify="center")
        for i in range(len(pts) - 1, max(len(pts) - 1 - rows, -1), -1):
            ts, v = pts[i]
            d = v - pts[i - 1][1] if i > 0 else 0
            arrow = Text("▲", style="red") if d > 0.04 else Text("▼", style="cyan") if d < -0.04 else Text("=", style="grey50")
            t.add_row(fmt_ts(ts), Text(f"{v:.1f}", style=ZONE_COLOR[st.zone(v)]), arrow)
        tables.append(t)
    return Group(
        Panel(tbl, title="máximos e mínimos", title_align="left", border_style="grey37", box=box.ROUNDED),
        Panel(Columns(tables, equal=True, expand=True), title="últimas leituras", title_align="left",
              border_style="grey37", box=box.ROUNDED),
    )


def page_events(st, ui, tick, size):
    rows = max(3, size.height - 3 - 3 - 4)
    evs = [e for e in st.events if ui.readings or e[1] != "reading"][:rows]
    grid = Table.grid(padding=(0, 2))
    for ts, kind, msg, style in evs:
        sym = {"reading": "·", "alert": "●", "sys": "◆"}[kind]
        grid.add_row(Text(ts, style="grey50"), Text(sym, style=style), Text(msg, style=style if kind != "reading" else "grey70"))
    if not evs:
        grid.add_row(Text("sem eventos", style="grey50"))
    sub = f"leituras: {'visíveis' if ui.readings else 'ocultas'} (r)"
    return Panel(grid, title="eventos em tempo real", title_align="left", subtitle=sub,
                 border_style="grey37", box=box.ROUNDED, height=rows + 2)


def chart(pts, st, width, height, win_s):
    LW = 8
    if not pts:
        return Text("sem dados ainda…", style="grey62")
    end = pts[-1][0]
    start = end - win_s if win_s else pts[0][0]
    start = max(start, pts[0][0])
    pts = [p for p in pts if p[0] >= start]
    pw = max(10, width - LW)
    span = max(end - start, 1e-6)
    sums, cnt = [0.0] * pw, [0] * pw
    for ts, v in pts:
        i = min(pw - 1, int((ts - start) / span * pw))
        sums[i] += v
        cnt[i] += 1
    cols, last = [], None
    for i in range(pw):
        if cnt[i]:
            last = sums[i] / cnt[i]
        cols.append(last)
    vals = [c for c in cols if c is not None]
    vmin, vmax = min(vals), max(vals)
    mid = (vmin + vmax) / 2
    half = max(vmax - vmin, 4.0) * 0.6
    ymin, ymax = mid - half, mid + half
    total = height * 8
    to_row = lambda v: min(height - 1, max(0, int((v - ymin) / (ymax - ymin) * height)))
    levels = [None if c is None else int(round((c - ymin) / (ymax - ymin) * total)) for c in cols]

    labels, marks = {}, set()
    for ref in (st.lo, st.hi):
        if ymin < ref < ymax:
            r = height - 1 - to_row(ref)
            labels[r] = f"{ref:6.1f}° "
            marks.add(r)
    for r, v in ((0, ymax), (height - 1, ymin), (height // 2, mid)):
        labels.setdefault(r, f"{v:6.1f}° ")

    out = Text()
    for r in range(height):
        rb = height - 1 - r
        out.append(labels.get(r, " " * LW), style="grey50")
        for c in range(pw):
            lv = levels[c]
            fill = (lv - rb * 8) if lv is not None else 0
            if fill >= 8:
                out.append("█", style=ZONE_COLOR[st.zone(cols[c])])
            elif fill > 0:
                out.append(BLOCKS[fill], style=ZONE_COLOR[st.zone(cols[c])])
            elif r in marks:
                out.append("┈", style="grey35")
            else:
                out.append(" ")
        out.append("\n")
    fmt = "%H:%M:%S" if span < 1800 else "%H:%M" if span < 86400 else "%d/%m %H:%M"
    a, b = time.strftime(fmt, time.localtime(start)), time.strftime(fmt, time.localtime(end))
    out.append(" " * LW + a + " " * max(1, pw - len(a) - len(b)) + b, style="grey50")
    return out


def page_charts(st, ui, tick, size):
    ids = sorted(st.sensors)
    if not ids:
        return waiting()
    ui.sel %= len(ids)
    sid = ids[ui.sel]
    s = st.sensors[sid]
    wname, wsec = WINDOWS[ui.win]

    tabs = Text()
    for i, k in enumerate(ids):
        tabs.append(f" {k} ", style="black on green" if i == ui.sel else "grey70")
        tabs.append(" ")
    tabs.append(f"   janela: {wname}", style="bold")

    pts = st.series.get(sid, [])
    shown = [p for p in pts if wsec is None or p[0] >= (pts[-1][0] - wsec)] if pts else []
    stats = Text(style="grey70")
    if shown:
        vs = [v for _, v in shown]
        stats.append(f"agora {s['temp']:.1f}°C" if s["online"] and s["temp"] is not None else "sem sinal", style="bold")
        stats.append(f"   mín {min(vs):.1f}°   máx {max(vs):.1f}°   Δ {vs[-1] - vs[0]:+.1f}°")

    h = max(6, size.height - 16)
    body = Group(tabs, stats, Text(""), chart(pts, st, size.width - 6, h, wsec))
    return Panel(body, title=f"{sid} · temperatura", title_align="left", border_style=ZONE_COLOR[st.zone(s['temp'] if s['online'] else None)],
                 box=box.ROUNDED, padding=(0, 1))


PAGE_FUNCS = [page_home, page_history, page_events, page_charts]


def header(st):
    temps = [s["temp"] for s in st.sensors.values() if s["online"] and s["temp"] is not None]
    avg = f"média {sum(temps) / len(temps):.1f}°C" if temps else "sem dados"
    link_color = {"ligado": "green", "sem ligação": "red"}.get(st.link, "yellow")
    head = Table.grid(expand=True)
    head.add_column(width=3)
    head.add_column(justify="center", ratio=1)
    head.add_column(justify="right")
    head.add_row(
        SPINNER if st.link == "ligado" else Text("!", style="red"),
        Text("✿  E S T U F A  ✿", style="bold green"),
        Text.assemble((st.link, link_color), ("  ·  ", "grey50"), (avg, "white"), ("  ·  ", "grey50"),
                      (time.strftime("%H:%M:%S"), "grey70")),
    )
    return Panel(head, border_style="green", box=box.HEAVY, subtitle=f"ideal {st.lo:g}–{st.hi:g}°C")


def footer(ui):
    t = Text()
    for i, name in enumerate(PAGES):
        t.append(f" {i + 1} {name} ", style="black on green" if i == ui.page else "grey70")
        t.append(" ")
    hint = {2: "r leituras", 3: "←/→ sensor · w janela"}.get(ui.page, "")
    t.append("  Tab página", style="grey50")
    if hint:
        t.append(f" · {hint}", style="grey50")
    t.append(" · q sair", style="grey50")
    return Panel(t, border_style="grey37", box=box.ROUNDED)


def render(st, tick, ui, size):
    return Group(header(st), PAGE_FUNCS[ui.page](st, ui, tick, size), footer(ui))


# ───────────────────────── main ─────────────────────────
async def amain(args):
    state, ui = State(args.lo, args.hi), UI()
    uri = args.gateway if "://" in args.gateway else f"coap://{args.gateway}/sensors"
    net = asyncio.create_task(demo_loop(state) if args.demo else connect_loop(state, uri))
    tick, quit_ = 0, False
    console = Console()
    try:
        with Keys() as keys, Live(console=console, screen=True, auto_refresh=False) as live:
            while not quit_:
                while keys.queue:
                    quit_ = ui.key(keys.queue.popleft()) or quit_
                live.update(render(state, tick, ui, console.size), refresh=True)
                tick += 1
                await asyncio.sleep(0.1)
    finally:
        net.cancel()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Dashboard CLI da estufa (CoAP)")
    ap.add_argument("--gateway", default="127.0.0.1", help="IP/host do gateway ou URI completo")
    ap.add_argument("--lo", type=float, default=18, help="limite inferior ideal (°C)")
    ap.add_argument("--hi", type=float, default=28, help="limite superior ideal (°C)")
    ap.add_argument("--demo", action="store_true", help="dados simulados, sem rede")
    try:
        asyncio.run(amain(ap.parse_args()))
    except KeyboardInterrupt:
        pass