#!/usr/bin/env python3
"""Estufa — Dashboard CoAP de terminal.

Objetivo:
    Apresentar os dados de temperatura e o estado dos ESP32 recebidos
    do gateway Raspberry Pi. O dashboard atua como cliente CoAP e
    subscreve o recurso /sensors através de GET com Observe = 0.
    Não comunica diretamente com os ESP32 nem realiza polling dos sensores.

Requisitos:
    Python 3.11 ou superior, rich e aiocoap (para comunicação real).
    Instalação das dependências:
        python -m pip install rich aiocoap

Comandos de execução (num terminal interativo):
    python client_documentado.py --gateway 10.66.122.215
    python client_documentado.py --demo

Argumentos opcionais:
    --lo       Limite térmico inferior (18 °C por defeito).
    --hi       Limite térmico superior (28 °C por defeito).
    --timeout  Espera máxima entre notificações (15 s por defeito).
    --gateway  IP/host ou URI CoAP completo (127.0.0.1 por defeito).
    --demo     Executar sem comunicação de rede.

Navegação:
    1/2/3 ou setas esquerda/direita: Estufa, Gráficos e Eventos.
    J/K ou setas cima/baixo: navegar nos eventos; R: eventos recentes.
    Q ou Ctrl+C: sair.

Os eventos são mantidos em memória durante a sessão, sem criar um
ficheiro de logs. Os gráficos representam a ordem dos valores recebidos,
não intervalos de tempo uniformes.
"""
# Bibliotecas padrão: argumentos, concorrência assíncrona, JSON, validação,
# relógio, simulação e acesso ao terminal.
import argparse
import asyncio
import json
import math
import os
import random
import sys
import time
from collections import deque
from contextlib import contextmanager, suppress

# Componentes Rich utilizados para construir a interface no terminal.
from rich import box
from rich.align import Align
from rich.console import Console, Group
from rich.panel import Panel
from rich.live import Live
from rich.table import Table
from rich.text import Text

# Paleta de cores, estados térmicos, páginas e níveis de eventos.
GREEN = '#83c99a'
MUTED = '#879b91'
COLORS = {'frio': '#81c9fa', 'ideal': GREEN, 'quente': '#f5ad72', 'offline': MUTED, 'reconectar': '#e6c86e'}
LABELS = {'frio': 'FRIO', 'ideal': 'IDEAL', 'quente': 'QUENTE', 'offline': 'SEM SINAL', 'reconectar': 'A RECONECTAR'}
PAGES = ('Estufa', 'Gráficos', 'Eventos')
LEVELS = {'INFO': MUTED, 'OK': GREEN, 'AVISO': '#f5ad72', 'ERRO': '#ff8787'}


# Valida números recebidos; aceita None para dados indisponíveis e rejeita
# booleanos, valores não numéricos, NaN e infinito.
def number(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError('valor numérico inválido')
    return float(value)


# Formata a temperatura em graus Celsius; representa a ausência por um travessão.
def fmt(value):
    return '—' if value is None else f'{value:.1f} °C'


# Valida os campos de texto opcionais do JSON.
def optional_str(value):
    if value is not None and not isinstance(value, str):
        raise ValueError('texto inválido')
    return value


# Estado partilhado entre a comunicação de rede e a interface.
class State:
    def __init__(self, lo, hi, demo=False):
        self.lo, self.hi, self.demo = lo, hi, demo
        # Dados dos sensores identificados pelo respetivo ID e estado do gateway.
        self.sensors = {}
        self.link = 'a ligar'
        # Histórico em memória dos 500 eventos mais recentes; não escreve em disco.
        self.events = deque(maxlen=500)
        self.event_offset = 0
        # Página ativa, contador de snapshots aceites e instante da última receção.
        self.page = 0
        self.received = 0
        self.last_rx = None
        self.last_error = None
        self.log('INFO', 'Aplicação iniciada' + (' — dados simulados' if demo else ''))

    # Regista um evento com data e hora, colocando os mais recentes no início.
    def log(self, level, message):
        # Ajusta a posição de leitura se o utilizador estiver a consultar eventos antigos.
        if self.event_offset:
            self.event_offset = min(self.event_offset + 1, 499)
        self.events.appendleft((time.strftime('%Y-%m-%d %H:%M:%S'), level, str(message)))

    # Regista apenas alterações do estado de comunicação com o gateway.
    def set_link(self, link, reason=None):
        if link != self.link:
            self.link = link
            self.log({'ligado': 'OK', 'sem ligação': 'ERRO', 'instável': 'AVISO'}.get(link, 'INFO'),
                     f'Gateway: {link}' + (f' ({reason})' if reason else ''))

    # Classifica a temperatura segundo os limites térmicos configurados.
    def zone(self, t):
        if t is None:
            return 'offline'
        return 'frio' if t < self.lo else 'quente' if t > self.hi else 'ideal'

    # Só apresenta a temperatura atual se o sensor estiver online e existir
    # comunicação com o gateway (incluindo o estado temporário instável).
    def current(self, sensor):
        return sensor['temp'] if self.link in ('ligado', 'instável') and sensor['online'] else None

    def apply(self, data):
        # Validar todo o snapshot antes de alterar o estado.
        if not isinstance(data, dict):
            raise ValueError('snapshot não é um objeto JSON')
        now = time.monotonic()
        validated = {}
        # Valida cada sensor do snapshot, sem alterar ainda o estado anterior.
        for sid, raw in data.items():
            if not isinstance(sid, str) or not isinstance(raw, dict):
                raise ValueError('sensor inválido')
            if not isinstance(raw['online'], bool) or not isinstance(raw['history'], list):
                raise ValueError(f'{sid}: estado ou histórico inválido')
            history = [number(v) for v in raw['history']]
            if any(v is None for v in history):
                raise ValueError(f'{sid}: histórico inválido')
            # Normaliza temperatura e idade; a idade é fornecida pelo gateway.
            temp = number(raw['temp'])
            age = number(raw['age'])
            # Campos opcionais (gateways antigos não os enviam)
            retry_in = number(raw.get('retry_in'))
            attempts = number(raw.get('attempts')) or 0
            # Prepara o estado validado, convertendo o prazo relativo de nova tentativa
            # num instante do relógio monotónico local.
            validated[sid] = dict(temp=temp, online=raw['online'] and temp is not None,
                                  age=None if age is None else max(0, age),
                                  min=number(raw['min']), max=number(raw['max']),
                                  history=history, received_at=now,
                                  mode=optional_str(raw.get('mode')),
                                  status=optional_str(raw.get('status')),
                                  error=optional_str(raw.get('error')),
                                  attempts=int(attempts),
                                  retry_at=None if retry_in is None else now + max(0, retry_in))
        # Compara os estados anterior e atual para registar eventos relevantes.
        for sid, sensor in validated.items():
            old = self.sensors.get(sid)
            if (old and not sensor['online'] and sensor['attempts']
                    and sensor['attempts'] != old.get('attempts')):
                self.log('AVISO', f'{sid}: tentativa {sensor["attempts"]} falhou'
                                  + (f' ({sensor["error"]})' if sensor['error'] else ''))
            # Identifica alterações do modo Observe/Polling reportado pelo gateway.
            if old and old.get('mode') and sensor['mode'] and old['mode'] != sensor['mode']:
                self.log('INFO', f'{sid}: modo {old["mode"]} -> {sensor["mode"]}')
            # Deteta transições entre estados térmicos e indisponibilidade.
            zone = self.zone(sensor['temp'] if sensor['online'] else None)
            old_zone = self.zone(old['temp'] if old['online'] else None) if old else None
            if old is None:
                self.log('INFO', f'{sid}: detetado ({LABELS[zone]})')
            elif old_zone != zone:
                level = 'OK' if zone == 'ideal' else 'ERRO' if zone == 'offline' else 'AVISO'
                self.log(level, f'{sid}: {LABELS[old_zone]} -> {LABELS[zone]}')
        # Regista sensores que deixaram de constar no snapshot recebido.
        for sid in self.sensors.keys() - validated.keys():
            self.log('AVISO', f'{sid}: removido do snapshot')
        # Substitui o estado apenas após validar todos os dados e registar eventos.
        self.sensors = validated
        self.received += 1
        self.last_rx = now
        self.last_error = None

    # Aceita uma resposta CoAP bem-sucedida e interpreta o payload JSON.
    def accept(self, response):
        if not response.code.is_successful():
            raise ValueError(f'CoAP: {response.code}')
        self.apply(json.loads(response.payload))
        self.set_link('ligado')


# Comunicação CoAP com o gateway e recuperação automática da subscrição.
async def connect_loop(state, uri, timeout):
    import aiocoap
    # Repete a tentativa de subscrição enquanto o dashboard estiver em execução.
    while True:
        ctx = None
        req = None
        try:
            state.set_link('a ligar')
            ctx = await aiocoap.Context.create_client_context()
            # GET com Observe = 0: pede o estado inicial e subscreve as notificações.
            req = ctx.request(aiocoap.Message(code=aiocoap.GET, uri=uri, observe=0))
            # Espera até 5 segundos pela resposta inicial do gateway.
            first = await asyncio.wait_for(req.response, 5)
            # O dashboard exige Observe; não existe fallback para polling neste cliente.
            if first.opt.observe is None:
                raise ConnectionError(f'GET {first.code}: recurso sem Observe')
            state.accept(first)
            # Recebe notificações sem enviar novos GET periódicos. O timeout de
            # 15 segundos (por defeito) é aplicado à espera de cada notificação.
            iterator = req.observation.__aiter__()
            while True:
                response = await asyncio.wait_for(anext(iterator), timeout)
                state.accept(response)
        # Preserva o cancelamento da tarefa para permitir o encerramento correto.
        except asyncio.CancelledError:
            raise
        # Em caso de falha, regista o motivo e assinala a ligação como indisponível.
        except Exception as exc:
            reason = 'tempo de espera excedido' if isinstance(exc, TimeoutError) else str(exc) or type(exc).__name__
            state.last_error = reason
            state.set_link('sem ligação', reason)
        finally:
            # Cancela localmente a observação e encerra o contexto antes de voltar a ligar.
            if req is not None and req.observation is not None:
                with suppress(Exception):
                    if not getattr(req.observation, 'cancelled', False):
                        req.observation.cancel()
            if ctx is not None:
                with suppress(Exception):
                    await ctx.shutdown()
        # Espera 2 segundos antes de tentar novamente a subscrição.
        await asyncio.sleep(2)


# Monitorização preventiva da comunicação dashboard–gateway.
async def watchdog(state, timeout, soft_ratio=0.5):
    """Mostra 'instável' antes de o timeout dar a ligação por perdida."""
    # Com os valores por defeito, assinala instabilidade após mais de 7,5 s
    # sem um snapshot válido, verificando a condição a cada segundo.
    soft = timeout * soft_ratio
    while True:
        await asyncio.sleep(1)
        if (state.link == 'ligado' and state.last_rx is not None
                and time.monotonic() - state.last_rx > soft):
            state.set_link('instável', 'sem batimento do gateway, a tentar reestabelecer')


# Modo de demonstração: simula dois sensores sem utilizar a rede.
async def demo_loop(state):
    values = {'estufa-1': 24.0, 'estufa-2': 17.0}
    hist = {sid: deque(maxlen=30) for sid in values}
    mins, maxs = dict(values), dict(values)
    while True:
        data = {}
        # Gera temperaturas aleatórias limitadas e mantém os últimos 30 valores.
        for sid, t in values.items():
            t = max(5, min(40, t + random.uniform(-0.7, 0.9)))
            values[sid] = t
            hist[sid].append(round(t, 2))
            mins[sid], maxs[sid] = min(mins[sid], t), max(maxs[sid], t)
            data[sid] = dict(temp=t, online=True, age=0, min=mins[sid], max=maxs[sid], history=list(hist[sid]))
        # Usa o mesmo tratamento de snapshots do modo real, com dados simulados.
        state.apply(data)
        state.set_link('ligado')
        await asyncio.sleep(1.5)


# Representação gráfica da planta conforme o estado térmico.
def plant(zone, tick):
    if zone == 'offline':
        return ['    ?    ', '    |    ', '   [_]   ']
    if zone == 'quente':
        return ['  ~ ~ ~  ', '   \\|/   ', '   [_]   ']
    if zone == 'frio':
        return ['  * . *  ', '   \\|/   ', '   [_]   ']
    return [('   \\|/   ' if tick % 8 < 4 else '   /|\\   '), '    |    ', '   [_]   ']


# Cabeçalho com estado da rede, temperaturas disponíveis e navegação.
def header(state, width):
    temps = [state.current(s) for s in state.sensors.values()]
    temps = [t for t in temps if t is not None]
    # Calcula a média apenas das temperaturas atualmente disponíveis.
    avg = sum(temps) / len(temps) if temps else None
    link = {'ligado': GREEN, 'sem ligação': '#ff8787'}.get(state.link, '#f5ad72')
    line = Text.assemble(('ESTUFA / ', f'bold {GREEN}'), ('monitorização CoAP', 'bold white'),
                         ('   DEMONSTRAÇÃO' if state.demo else '   REDE REAL', 'bold yellow' if state.demo else MUTED))
    label = 'A TENTAR REESTABELECER…' if state.link == 'instável' else state.link.upper()
    info = Text.assemble((label, f'bold {link}'),
                         (f'  |  {len(temps)}/{len(state.sensors)} sensores  |  Média {fmt(avg)}  |  {time.strftime("%H:%M:%S")}', 'white'))
    tabs = Text()
    for i, name in enumerate(PAGES):
        tabs.append(f' {i+1} {name} ', style='bold black on #83c99a' if state.page == i else f'bold {MUTED}')
        tabs.append('  ')
    return Panel(Group(line, info, tabs), box=box.ROUNDED, border_style=GREEN, padding=(0, 1))


def link_line(s, state, tick):
    """Linha de estado da ligação gateway -> ESP."""
    # Distingue falhas do gateway de falhas de comunicação gateway–ESP32.
    if state.link not in ('ligado', 'instável'):
        return Text('Sem ligação ao gateway', style=MUTED)
    if s['online']:
        return Text(f'Modo: {(s["mode"] or "—").upper()}', style=MUTED)
    # Apresenta a tentativa de recuperação e a espera reportadas pelo gateway.
    status = s.get('status')
    tentativa = f'tentativa {s["attempts"] + 1}' if s['attempts'] else '1.ª tentativa'
    if status == 'à espera' and s.get('retry_at') is not None:
        secs = max(0, s['retry_at'] - time.monotonic())
        msg = f'{tentativa.capitalize()} em {secs:.0f} s' + (f' · {s["error"]}' if s['error'] else '')
    elif status in ('a tentar', 'à espera'):
        msg = f'A ligar ao sensor{"." * (tick // 3 % 4):<3} ({tentativa})'
    else:
        msg = 'Sensor offline'
    return Text(msg, style=COLORS['reconectar'], no_wrap=True, overflow='ellipsis')


# Cartão de uma divisão: temperatura, extremos, idade e estado do sensor.
def room_card(sid, s, state, tick, index):
    t = state.current(s)
    zone = state.zone(t)
    # Distingue um sensor em recuperação de um sensor indisponível.
    reconnecting = (zone == 'offline' and state.link in ('ligado', 'instável')
                    and s.get('status') in ('a tentar', 'à espera'))
    label_zone = 'reconectar' if reconnecting else zone
    color = COLORS[label_zone]
    # Atualiza a idade dos dados localmente entre notificações do gateway.
    # Não corresponde necessariamente ao instante físico da leitura do DHT11.
    age = s['age']
    age = None if age is None else age + max(0, time.monotonic() - s['received_at'])
    body = Group(
        Align.center(Text(f'QUARTO {index:02d}', style=f'bold {MUTED}')),
        Align.center(Text(sid, style='white')),
        Align.center(Text('\n'.join(plant(zone, tick)), style=color)),
        Align.center(Text(fmt(t), style=f'bold {color}')),
        Align.center(Text(LABELS[label_zone], style=f'bold {color}')),
        Align.center(Text(f'Mín {fmt(s["min"])}  /  Máx {fmt(s["max"])}', style=MUTED)),
        Align.center(Text('Sem leitura' if age is None else f'Última leitura há {age:.0f} s', style=MUTED)),
        Align.center(link_line(s, state, tick)),
    )
    return Panel(body, box=box.ROUNDED, border_style=color, padding=(0, 1))


# Página Estufa: disposição dos cartões de sensores e representação da estufa.
def home(state, width, height, tick):
    # Telhado em caracteres ASCII, centrado sobre as duas divisões.
    roof_width = min(60, width - 12)
    roof_lines = []
    for i in range(3):
        inside = roof_width - 2 - 2*(2-i)*4
        roof_lines.append((' ' * ((2-i)*4)) + '/' + (('-' if i == 0 else ' ') * (inside//2-1)) + '+' + (('-' if i == 0 else ' ') * (inside-inside//2)) + chr(92))
    roof_lines.append('+' + '-'*(roof_width-2) + '+')
    roof = Align.center(Text('\n'.join(roof_lines), style=GREEN))
    if not state.sensors:
        return Panel(Group(roof, Align.center(Text('À espera dos sensores do gateway…', style=MUTED)),
                           Align.center(Text(state.last_error or 'A estabelecer ligação CoAP', style=MUTED))),
                     title='Estufa / visão geral', border_style=GREEN)
    # Organiza os cartões por identificador, em até duas colunas.
    cards = [room_card(sid, s, state, tick, i) for i, (sid, s) in enumerate(sorted(state.sensors.items()), 1)]
    rooms = Table.grid(expand=True, padding=(0, 1))
    cols = min(2, len(cards))
    for _ in range(cols):
        rooms.add_column(ratio=1)
    for i in range(0, len(cards), cols):
        rooms.add_row(*cards[i:i+cols])
    # Oculta o telhado se a altura do terminal for insuficiente.
    sections = [] if height < 28 else [roof]
    sections += [rooms, Align.center(Text(f'Intervalo térmico configurado: {state.lo:g}–{state.hi:g} °C', style=MUTED))]
    if state.last_error:
        sections.append(Text(state.last_error, style='#ff8787'))
    return Panel(Group(*sections), title='01 / Estufa', border_style=GREEN, box=box.ROUNDED, padding=(0, 1))


# Desenha o histórico de temperaturas de um sensor em caracteres de terminal.
def graph(sid, sensor, state, width, rows, low, high):
    from itertools import groupby

    color = COLORS[state.zone(state.current(sensor))]
    # width é a largura total do painel interno. Descontar moldura,
    # padding e as nove colunas reservadas ao eixo vertical.
    plot_width = max(2, width - 13)
    # Limita a representação à quantidade de pontos que cabe no gráfico.
    vals = sensor['history'][-plot_width:]
    n = len(vals)
    if not n:
        return Panel(Text('Ainda sem amostras.', style=MUTED),
                     title=Text(sid), border_style=MUTED, padding=(0, 1))

    # Cria a grelha e converte as amostras em coordenadas horizontais e verticais.
    grid = [[' '] * plot_width for _ in range(rows)]
    # Cada ponto é um valor do histórico. A distância horizontal é apenas
    # ordinal: não representa segundos nem a frequência de recolha.
    xs = ([plot_width - 1] if n == 1 else
          [round(i * (plot_width - 1) / (n - 1)) for i in range(n)])
    ys = [max(0, min(rows - 1, round((high - v) / (high - low) * (rows - 1))))
          for v in vals]

    # Ligar os pontos apenas como guia visual (Bresenham).
    # Os asteriscos, colocados depois, identificam os valores do histórico.
    for i in range(1, n):
        x, y = xs[i - 1], ys[i - 1]
        x1, y1 = xs[i], ys[i]
        dx, dy = abs(x1 - x), -abs(y1 - y)
        sx, sy = (1 if x < x1 else -1), (1 if y < y1 else -1)
        err = dx + dy
        while (x, y) != (x1, y1):
            grid[y][x] = '·'
            e2 = 2 * err
            if e2 >= dy:
                err += dy
                x += sx
            if e2 <= dx:
                err += dx
                y += sy
        grid[y1][x1] = '·'
    for x, y in zip(xs, ys):
        grid[y][x] = '*'

    # Constrói o eixo vertical e formata os pontos e segmentos do gráfico.
    plot = Text(no_wrap=True, overflow='crop')
    for y, row in enumerate(grid):
        label = (f'{high - y * (high - low) / (rows - 1):6.1f}'
                 if y in (0, rows // 2, rows - 1) else ' ' * 6)
        plot.append(label + ' | ', style=MUTED)
        # Agrupar caracteres contíguos com o mesmo estilo.
        for measured, chars in groupby(row, key=lambda ch: ch == '*'):
            plot.append(''.join(chars), style=f'bold {color}' if measured else MUTED)
        plot.append('\n')
    plot.append('       +' + '-' * (plot_width + 1), style=MUTED)
    stats = Text(f'{n}/{len(sensor["history"])} pts | Mín {fmt(sensor["min"])} | Máx {fmt(sensor["max"])}',
                 style=MUTED, no_wrap=True, overflow='ellipsis')
    return Panel(Group(plot, stats), title=Text(f'{sid}  /  {fmt(state.current(sensor))}'),
                 border_style=color, padding=(0, 1))


# Página Gráficos: usa a mesma escala térmica para todos os sensores.
def graphs(state, width, height):
    if not state.sensors:
        return Panel(Text('À espera de dados…', style=MUTED), title='02 / Gráficos', border_style=GREEN)
    all_values = [v for s in state.sensors.values() for v in s['history']]
    low = math.floor(min(all_values, default=0)) - 1
    high = math.ceil(max(all_values, default=1)) + 1
    # Cabeçalho (5), rodapé (1), painel externo (2), legenda (1).
    # Cada painel interno usa mais quatro linhas além da área do gráfico.
    rows = max(3, (height - 9) // len(state.sensors) - 4)
    panels = [graph(sid, s, state, width - 4, rows, low, high)
              for sid, s in sorted(state.sensors.items())]
    legend = Text('°C | * amostra real | Ordem, não tempo | Escala comum',
                  style=MUTED, no_wrap=True, overflow='ellipsis')
    return Panel(Group(legend, *panels), title='02 / Gráficos',
                 border_style=GREEN, padding=(0, 1))


# Página Eventos: consulta paginada dos eventos mantidos em memória.
def events(state, height):
    count = max(1, height-15)
    total = len(state.events)
    # Limita o deslocamento aos eventos existentes e ao espaço disponível.
    state.event_offset = min(state.event_offset, max(0, total-count))
    items = list(state.events)[state.event_offset:state.event_offset+count]
    table = Table(box=box.SIMPLE, expand=True, padding=(0, 1))
    table.add_column('Data / hora', width=19, no_wrap=True, style=MUTED)
    table.add_column('Nível', width=6, no_wrap=True)
    table.add_column('Evento', ratio=1, no_wrap=True, overflow='ellipsis')
    for ts, level, msg in items:
        table.add_row(ts, Text(level, style=f'bold {LEVELS[level]}'), Text(msg))
    title = f'{total} eventos nesta sessão  |  {state.event_offset+1 if total else 0}–{state.event_offset+len(items)} de {total}'
    return Panel(Group(Text(title, style=MUTED), table, Text('J/K ou setas: navegar  |  R: voltar ao mais recente', style=MUTED)),
                 title='03 / Eventos', border_style=GREEN, padding=(0, 1))


# Renderiza a página selecionada e o rodapé com estatísticas de receção.
def render(state, width, height, tick):
    if width < 62 or height < 24:
        return Panel(Text('Aumenta a janela para pelo menos 62 colunas x 24 linhas.\n1/2/3: páginas  |  Q: sair', style=GREEN))
    page = (lambda: home(state, width, height, tick), lambda: graphs(state, width, height), lambda: events(state, height))[state.page]()
    last = '—' if state.last_rx is None else f'{time.monotonic()-state.last_rx:.0f}s'
    footer = Text.assemble(('1–3', 'bold white'), (' páginas  ', MUTED), ('Q', 'bold white'), (' sair  |  ', MUTED),
                           (f'Mensagens recebidas: {state.received}  |  Última há {last}', MUTED))
    return Group(header(state, width), page, Align.center(footer))


# Leitura não bloqueante do teclado, com suporte para Windows e Unix.
@contextmanager
def keyboard():
    if os.name == 'nt':
        # Windows: utiliza msvcrt para ler teclas sem interromper a interface.
        import msvcrt
        def read():
            if not msvcrt.kbhit():
                return None
            key = msvcrt.getwch()
            if key in ('\x00', '\xe0'):
                return {'H': 'up', 'P': 'down', 'K': 'left', 'M': 'right'}.get(msvcrt.getwch())
            return key.lower()
        yield read
    else:
        # Unix: utiliza select e termios para ler teclas no terminal.
        import select
        import termios
        import tty
        # Guarda a configuração inicial do terminal para a restaurar no fim.
        fd = sys.stdin.fileno()
        saved = termios.tcgetattr(fd)
        pending = bytearray()
        def read():
            if select.select([fd], [], [], 0)[0]:
                pending.extend(os.read(fd, 64))
            if not pending:
                return None
            # Interpreta sequências de escape das teclas de direção.
            if pending[0] == 27:
                if len(pending) < 3:
                    return None
                seq = bytes(pending[:3]); del pending[:3]
                return {b'\x1b[A':'up', b'\x1b[B':'down', b'\x1b[C':'right', b'\x1b[D':'left'}.get(seq)
            return chr(pending.pop(0)).lower()
        try:
            tty.setcbreak(fd)
            yield read
        finally:
            # Restaura a configuração original mesmo perante uma exceção.
            termios.tcsetattr(fd, termios.TCSADRAIN, saved)


# Interpreta teclas de navegação; devolve False quando se pretende sair.
def handle_key(state, key):
    if key in ('q', '\x03'):
        return False
    if key in ('1', '2', '3'):
        state.page = int(key)-1
    elif key == 'right':
        state.page = (state.page+1)%3
    elif key == 'left':
        state.page = (state.page-1)%3
    elif state.page == 2:
        if key in ('j', 'down'):
            state.event_offset += 1
        elif key in ('k', 'up'):
            state.event_offset = max(0, state.event_offset-1)
        elif key == 'r':
            state.event_offset = 0
    return True


# Coordena as tarefas assíncronas de rede/simulação e a interface Rich.
async def amain(args):
    console = Console()
    # O modo interativo requer um terminal real, não uma saída redirecionada.
    if not sys.stdin.isatty() or not console.is_terminal:
        raise SystemExit('Executa a aplicação num terminal interativo (por exemplo, Windows Terminal).')
    # Verifica a dependência CoAP apenas quando é necessária comunicação real.
    if not args.demo:
        try:
            import aiocoap  # confirmar dependência antes de abrir o dashboard
        except ImportError as exc:
            raise SystemExit('Instala aiocoap: python -m pip install aiocoap') from exc
    state = State(args.lo, args.hi, args.demo)
    # Aceita um endereço do gateway ou uma URI CoAP completa.
    uri = args.gateway if '://' in args.gateway else f'coap://{args.gateway}/sensors'
    # Executa a comunicação ou simulação em paralelo lógico com a interface.
    # O watchdog só é necessário no modo de rede real.
    net = asyncio.create_task(demo_loop(state) if args.demo else connect_loop(state, uri, args.timeout))
    wd = None if args.demo else asyncio.create_task(watchdog(state, args.timeout))
    try:
        with keyboard() as read, Live(console=console, screen=True, auto_refresh=False) as live:
            tick = 0
            while True:
                # Propaga erros da tarefa de rede e verifica as teclas do utilizador.
                if net.done():
                    await net
                if not handle_key(state, read()):
                    break
                # Atualiza a interface a cada 0,15 s; não envia pedidos de rede neste ciclo.
                live.update(render(state, console.width, console.height, tick), refresh=True)
                tick += 1
                await asyncio.sleep(0.15)
    finally:
        # Cancela e aguarda as tarefas ao sair para libertar os recursos.
        net.cancel()
        if wd is not None:
            wd.cancel()
        with suppress(asyncio.CancelledError):
            await net
        if wd is not None:
            with suppress(asyncio.CancelledError):
                await wd


# Configura os argumentos de execução e valida os limites térmicos e timeout.
def main():
    ap = argparse.ArgumentParser(description='Estufa — dashboard CoAP de terminal')
    ap.add_argument('--gateway', default='127.0.0.1', help='IP/host ou URI CoAP completo do gateway')
    ap.add_argument('--demo', action='store_true', help='dados simulados, sem rede')
    ap.add_argument('--lo', type=float, default=18, help='limite térmico inferior')
    ap.add_argument('--hi', type=float, default=28, help='limite térmico superior')
    ap.add_argument('--timeout', type=float, default=15, help='segundos sem notificação antes de voltar a subscrever')
    args = ap.parse_args()
    if not all(map(math.isfinite, (args.lo, args.hi, args.timeout))) or args.lo >= args.hi or args.timeout <= 0:
        ap.error('limites térmicos inválidos ou timeout não positivo')
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        pass


# Ponto de entrada do programa.
if __name__ == '__main__':
    main()