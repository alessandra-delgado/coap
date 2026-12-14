#!/usr/bin/env python3
"""Gateway CoAP da estufa (Raspberry Pi).

- Lê a temperatura de cada ESP32: tenta Observe; se o ESP não suportar
  (ou não tiver lugar na lista de observadores), faz polling e volta a
  tentar Observe de --observe-retry em --observe-retry segundos.
- Cada sensor tem um prazo de validade próprio:
    Observe -> Max-Age da última notificação (+ margem)
    polling -> intervalo de polling + timeout do pedido (+ margem)
- Expõe um servidor CoAP próprio:  GET /sensors  (observável, JSON).
- De minuto a minuto escreve no log quantas mensagens cada sensor gerou,
  para comparar Observe vs polling.

Exemplo:
  python gateway.py \
      --sensor estufa-1=coap://192.168.1.50/temperature \
      --sensor estufa-2=coap://192.168.1.51/temperature
"""
# Dependências:
#   python -m pip install aiocoap
#
# Execução no Raspberry Pi (substituir os IP pelos dos ESP32):
#   python gateway.py --sensor estufa-1=coap://192.168.1.50/temperature --sensor estufa-2=coap://192.168.1.51/temperature
#
# Consultar as opções disponíveis:
#   python gateway.py --help
#
# O gateway desempenha dois papéis: cliente CoAP perante os ESP32
# e servidor CoAP perante os dashboards, através do recurso /sensors.
# Não é necessário ter um dashboard ligado para recolher temperaturas.
#
# Módulos da biblioteca padrão: argumentos, concorrência assíncrona,
# serialização JSON, registo de eventos, validação numérica e gestão de tempo.
import argparse
import asyncio
import json
import logging
import math
import time
from collections import deque

# Biblioteca de comunicação CoAP e definição de recursos do servidor.
import aiocoap
from aiocoap import resource

# Logger do gateway: apresenta informação e avisos durante a execução.
log = logging.getLogger("gateway")

# Temporizadores da aplicação, em segundos.
# REQ_TIMEOUT limita a espera pela resposta a um GET; as retransmissões
# CoAP são geridas pela biblioteca, não por este temporizador.
# O backoff abaixo é a espera entre novas tentativas da aplicação.
REQ_TIMEOUT = 8.0      # timeout de um GET (s); deixa o aiocoap retransmitir 1-2 vezes
SILENCE_MARGIN = 2.0   # margem sobre o Max-Age (s)
RETRY_MIN, RETRY_MAX = 1.0, 5.0  # backoff entre tentativas falhadas (s)


# Converte uma exceção numa mensagem de erro legível para o utilizador.
def describe(e):
    if isinstance(e, (asyncio.TimeoutError, TimeoutError)):
        return "sem resposta do ESP"
    return str(e) or type(e).__name__


# Interpreta a temperatura devolvida pelo ESP32, aceitando diferentes
# representações do payload. A validação de valores finitos ocorre em watch().
def parse_temp(payload: bytes) -> float:
    """Aceita texto simples ("23.5") ou JSON ({"temperature": 23.5})."""
    text = payload.decode().strip()
    try:
        return float(text)
    # Se não for texto numérico simples, tenta interpretar o conteúdo como JSON.
    except ValueError:
        data = json.loads(text)
        if isinstance(data, (int, float)):
            return float(data)
        for key in ("temperature", "temp", "t", "value"):
            if key in data:
                return float(data[key])
        raise ValueError(f"payload não reconhecido: {text!r}")


# Estado central dos dispositivos, mantido em memória.
# Guarda as últimas temperaturas, disponibilidade, histórico e contadores.
class Store:
    def __init__(self, history=30):
        self.history = history
        self.sensors = {}
        # Callback substituído pelo recurso observável após a sua criação.
        self.on_change = lambda: None

    # Inicializa o estado de um dispositivo antes do primeiro pedido.
    # ts representa o instante da última resposta válida; expires é o prazo
    # de validade dessa resposta. O histórico tem um limite de 30 entradas
    # por defeito, descartando automaticamente as mais antigas.
    def register(self, sid):
        self.sensors[sid] = {
            "temp": None, "ts": None, "expires": 0.0, "online": False,
            "mode": None, "min": None, "max": None,
            "history": deque(maxlen=self.history),
            "rx": 0, "tx": 0,  # contadores para comparar modos
            # estado da ligação ao ESP: "online" | "a tentar" | "à espera"
            "status": "a tentar", "attempts": 0, "error": None, "retry_at": None,
        }

    # Atualiza o estado após uma resposta ou notificação válida.
    def update(self, sid, temp, valid_for, mode):
        s = self.sensors[sid]
        now = time.time()
        # Regista a recuperação caso existam tentativas falhadas anteriores.
        if not s["online"] and s["attempts"]:
            log.info("%s: ligação restabelecida após %d tentativa(s)", sid, s["attempts"])
        # Repõe o estado online e limpa a informação de falha anterior.
        s["temp"], s["ts"], s["online"], s["mode"] = temp, now, True, mode
        s["status"], s["attempts"], s["error"], s["retry_at"] = "online", 0, None, None
        # Renova o prazo de validade e atualiza os extremos e o histórico.
        s["expires"] = now + valid_for
        s["min"] = temp if s["min"] is None else min(s["min"], temp)
        s["max"] = temp if s["max"] is None else max(s["max"], temp)
        s["history"].append(round(temp, 2))
        # Conta apenas respostas/notificações aceites pela aplicação.
        # A alteração do estado sinaliza uma atualização aos observadores.
        s["rx"] += 1
        self.on_change()

    def trying(self, sid):
        """O gateway está agora a enviar um pedido para (re)ligar ao ESP."""
        s = self.sensors[sid]
        if not s["online"] and s["status"] != "a tentar":
            s["status"], s["retry_at"] = "a tentar", None
            self.on_change()

    # Marca o dispositivo como indisponível sem apagar a última temperatura,
    # os valores mínimo/máximo ou o histórico de leituras.
    def set_offline(self, sid, reason, retry_in=None):
        """Falhou: guarda o motivo e quando será a próxima tentativa."""
        s = self.sensors[sid]
        if s["online"]:
            log.warning("%s offline (%s)", sid, reason)
        s["online"] = False
        s["error"] = reason
        if retry_in is None:          # o watch() ainda não reparou (prazo expirado)
            s["status"] = "a tentar"
        else:
            # Regista uma tentativa falhada e o instante da próxima tentativa.
            s["attempts"] += 1
            s["status"], s["retry_at"] = "à espera", time.time() + retry_in
        self.on_change()

    # Produz um retrato do estado de todos os dispositivos para o dashboard.
    # age é o tempo decorrido desde a última receção válida, e não desde
    # a medição física do DHT11. retry_in é o tempo restante até nova tentativa.
    # A deque é convertida em lista para permitir a serialização em JSON.
    def snapshot(self):
        now = time.time()
        return {
            sid: {
                "temp": s["temp"], "online": s["online"], "mode": s["mode"],
                "status": s["status"], "attempts": s["attempts"], "error": s["error"],
                "retry_in": None if s["retry_at"] is None else round(max(0, s["retry_at"] - now), 1),
                "age": None if s["ts"] is None else round(now - s["ts"], 1),
                "min": s["min"], "max": s["max"], "history": list(s["history"]),
            }
            for sid, s in self.sensors.items()
        }


# Recurso CoAP observável /sensors, que representa o gateway como servidor.
# Os clientes podem consultar o estado com GET ou subscrever com Observe.
class SensorsResource(resource.ObservableResource):
    def __init__(self, store):
        super().__init__()
        self.store = store
        # Uma mudança no Store solicita a atualização do recurso observável.
        store.on_change = self.updated_state  # notifica os observadores

    # Devolve o estado que já está em memória, sem consultar os ESP32
    # diretamente a cada pedido recebido do dashboard.
    async def render_get(self, request):
        payload = json.dumps(self.store.snapshot()).encode()
        return aiocoap.Message(payload=payload, content_format=50)  # 50 = JSON


# Tarefa assíncrona individual de monitorização de um ESP32.
# Começa por tentar uma subscrição Observe e recorre a polling quando
# a resposta inicial válida não inclui a opção Observe.
async def watch(ctx, store, sid, uri, args):
    """Observe com deteção por silêncio (Max-Age) e fallback para polling."""

    # Aceita apenas respostas 2.05 Content com temperatura numérica finita.
    def accept(resp, valid_for, mode):
        if resp.code != aiocoap.CONTENT:
            raise RuntimeError(f"resposta CoAP {resp.code}")
        temp = parse_temp(resp.payload)
        if not math.isfinite(temp):
            raise ValueError("temperatura inválida")
        store.update(sid, temp, valid_for, mode)

    # Calcula o limite de silêncio usando a opção Max-Age recebida
    # ou o valor de --silence quando a opção não tem um valor verdadeiro.
    # Acrescenta uma margem de tolerância de dois segundos.
    def silence_timeout(resp):
        max_age = resp.opt.max_age  # None se o ESP não enviar a opção
        return (max_age if max_age else args.silence) + SILENCE_MARGIN

    # Cancela a observação local quando ainda se encontra ativa.
    def cancel(observation):
        if observation is not None and not observation.cancelled:
            observation.cancel()

    sensor = store.sensors[sid]
    backoff = RETRY_MIN

    # Ciclo de monitorização e recuperação: volta a tentar Observe após
    # falhas ou após terminar o período de polling.
    while True:
        observation = None
        failed = False
        try:
            # Envia GET com Observe=0 para tentar estabelecer a subscrição.
            # O contador tx regista o pedido iniciado pela aplicação.
            store.trying(sid)
            sensor["tx"] += 1
            req = ctx.request(aiocoap.Message(code=aiocoap.GET, uri=uri, observe=0))
            observation = req.observation
            # Aguarda a primeira resposta até ao limite de REQ_TIMEOUT.
            first = await asyncio.wait_for(req.response, timeout=REQ_TIMEOUT)

            if first.opt.observe is not None:
                # ---------- Observe ----------
                # A presença de Observe na resposta indica que a subscrição
                # foi aceite. A primeira resposta também contém uma leitura.
                timeout = silence_timeout(first)
                accept(first, timeout, "observe")
                backoff = RETRY_MIN
                log.info("%s: Observe ativo (silêncio máx. %.0fs)", sid, timeout)
                # Consome notificações sucessivas sem iniciar um GET para
                # cada atualização de temperatura.
                iterator = observation.__aiter__()
                while True:
                    try:
                        # Aguarda uma notificação durante o prazo calculado.
                        resp = await asyncio.wait_for(iterator.__anext__(), timeout)
                    except asyncio.TimeoutError:
                        raise ConnectionError(f"silêncio > {timeout:.0f}s, a re-subscrever")
                    except StopAsyncIteration:
                        raise ConnectionError("subscrição terminada pelo ESP")
                    # Cada notificação válida renova o prazo de silêncio.
                    timeout = silence_timeout(resp)
                    accept(resp, timeout, "observe")
            else:
                # ---------- Polling ----------
                # Sem Observe na resposta, termina a observação local e
                # utiliza a leitura recebida como primeira leitura de polling.
                cancel(observation)
                observation = None
                # Validade de polling: intervalo de espera + timeout do GET
                # + margem (13 segundos com os valores por defeito).
                valid_for = args.poll + REQ_TIMEOUT + SILENCE_MARGIN
                accept(first, valid_for, "polling")
                backoff = RETRY_MIN
                log.info("%s: sem Observe, polling de %ss", sid, args.poll)
                # Após cerca de --observe-retry segundos, volta a tentar Observe.
                # O relógio monotónico é usado para controlar este intervalo.
                until = time.monotonic() + args.observe_retry
                while time.monotonic() < until:
                    # Espera entre pedidos; o período efetivo também inclui
                    # o tempo de resposta de cada GET.
                    await asyncio.sleep(args.poll)
                    sensor["tx"] += 1
                    req = ctx.request(aiocoap.Message(code=aiocoap.GET, uri=uri))
                    resp = await asyncio.wait_for(req.response, timeout=REQ_TIMEOUT)
                    accept(resp, valid_for, "polling")
                # sai do ciclo -> volta a tentar Observe

        # Permite o cancelamento da tarefa sem o tratar como falha do ESP32.
        except asyncio.CancelledError:
            raise
        # Uma falha de comunicação ou de validação marca o ESP32 offline
        # e prepara uma nova tentativa de subscrição.
        except Exception as e:
            reason = describe(e)
            log.warning("%s: %s (próxima tentativa em %.0fs)", sid, reason, backoff)
            store.set_offline(sid, reason, backoff)
            failed = True
        finally:
            # Cancelamento local; o ESP limpa a entrada quando o CON seguinte
            # não tiver ACK, ou quando o gateway voltar a subscrever (substitui).
            cancel(observation)

        # Espera progressiva entre tentativas falhadas: 1, 2, 4 e 5 segundos
        # (máximo de 5). Uma resposta inicial válida repõe o backoff em 1 s.
        # Este mecanismo é distinto das retransmissões de mensagens CON.
        if failed:
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, RETRY_MAX)


# Batimento do gateway para os dashboards: sinaliza uma atualização
# periódica do recurso /sensors, mesmo quando não há novas temperaturas.
async def heartbeat(store, interval):
    """Re-envia o snapshot aos observadores mesmo sem dados novos, para o
    client distinguir 'gateway vivo, sem alterações' de 'gateway em baixo'."""
    while True:
        await asyncio.sleep(interval)
        store.on_change()


# Verificação periódica da validade da última leitura de cada dispositivo.
# Não envia pedidos aos ESP32: a recuperação é gerida pela tarefa watch().
async def stale_checker(store):
    """Rede de segurança: marca offline quando o prazo do próprio sensor expira."""
    while True:
        await asyncio.sleep(1)
        now = time.time()
        for sid, s in store.sensors.items():
            if s["online"] and now > s["expires"]:
                store.set_offline(sid, "sem dados dentro do prazo")


# Estatísticas da aplicação, por dispositivo e por intervalo de tempo.
# tx conta pedidos iniciados; rx conta respostas/notificações válidas.
# Não contabiliza diretamente ACK, retransmissões internas da biblioteca
# ou todos os pacotes observados no Wireshark.
async def stats(store, every):
    while True:
        await asyncio.sleep(every)
        for sid, s in store.sensors.items():
            log.info("[stats] %s (%s): %d pedidos enviados, %d respostas/notificações em %.0fs",
                     sid, s["mode"] or "-", s["tx"], s["rx"], every)
            s["tx"] = s["rx"] = 0


# Inicialização do gateway, do servidor CoAP e das tarefas concorrentes.
async def main(args):
    store = Store()
    root = resource.Site()
    # Disponibiliza a descoberta de recursos através de /.well-known/core.
    root.add_resource(
        [".well-known", "core"],
        resource.WKCResource(root.get_resources_as_linkheader),
    )
    # Regista o recurso agregado e cria o contexto CoAP que permite
    # receber pedidos dos dashboards e enviar pedidos aos ESP32.
    root.add_resource(["sensors"], SensorsResource(store))
    bind = (args.bind, args.port) if args.bind else None
    ctx = await aiocoap.Context.create_server_context(root, bind=bind)

    # Tarefas de manutenção executadas em paralelo através de asyncio:
    # validade das leituras, batimento e estatísticas.
    tasks = [asyncio.create_task(stale_checker(store)),
             asyncio.create_task(heartbeat(store, args.heartbeat)),
             asyncio.create_task(stats(store, args.stats))]
    # Cria uma tarefa independente por dispositivo configurado em --sensor.
    for item in args.sensor:
        sid, uri = item.split("=", 1)
        store.register(sid)
        tasks.append(asyncio.create_task(watch(ctx, store, sid, uri, args)))
    log.info("gateway ativo em coap://0.0.0.0/sensors com %d sensores", len(args.sensor))
    # Mantém todas as tarefas em execução no mesmo ciclo de eventos.
    await asyncio.gather(*tasks)


# Ponto de entrada: configuração pela linha de comandos.
if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    # Identificador e URI de cada ESP32; pode ser indicado várias vezes.
    ap.add_argument("--sensor", action="append", required=True, metavar="ID=URI",
                    help="ex: estufa-1=coap://192.168.1.50/temperature (repetir por ESP)")
    # Intervalos e limites de espera configuráveis, em segundos.
    ap.add_argument("--poll", type=float, default=3, help="intervalo de polling (s), se o ESP não suportar Observe")
    ap.add_argument("--observe-retry", type=float, default=60,
                    help="em polling, de quanto em quanto tempo (s) volta a tentar Observe")
    ap.add_argument("--silence", type=float, default=30,
                    help="silêncio máximo (s) numa subscrição Observe se o ESP não enviar Max-Age "
                         "(tem de ser > batimento do ESP)")
    # Endereço de escuta opcional e porta do servidor CoAP.
    ap.add_argument("--bind", help="endereço onde escutar (por defeito todos)")
    ap.add_argument("--port", type=int, default=5683)
    # Frequência do batimento e do registo de estatísticas.
    ap.add_argument("--heartbeat", type=float, default=5,
                    help="intervalo (s) do batimento enviado aos observadores do gateway")
    ap.add_argument("--stats", type=float, default=60, help="intervalo (s) das estatísticas no log")
    # Interpreta os argumentos e configura a apresentação dos eventos.
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # Inicia o ciclo assíncrono; Ctrl+C permite interromper a execução.
    try:
        asyncio.run(main(args))
    except KeyboardInterrupt:
        pass
