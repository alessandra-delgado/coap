<div align="center">

# 🌱 CoAP: comunicação IoT numa estufa inteligente

**Monitorização distribuída de temperatura e avaliação experimental do protocolo CoAP**

![CoAP](https://img.shields.io/badge/protocolo-CoAP%20(RFC%207252)-2e7d32)
![Observe](https://img.shields.io/badge/Observe-RFC%207641-43a047)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776ab?logo=python&logoColor=white)
![ESP32](https://img.shields.io/badge/ESP32-Arduino-e7352c?logo=espressif&logoColor=white)
![Raspberry Pi](https://img.shields.io/badge/Raspberry%20Pi%20400-gateway-c51a4a?logo=raspberrypi&logoColor=white)
![Licença](https://img.shields.io/badge/licen%C3%A7a-GPL--3.0-blue)

*Como se comporta o CoAP em termos de eficiência de comunicação e latência em sistemas IoT?*

</div>

---

## Sobre o projeto

O **CoAP** (*Constrained Application Protocol*) é um protocolo RESTful leve, pensado para dispositivos IoT com poucos recursos, que corre sobre **UDP** com fiabilidade configurável.

Neste projeto, dois **ESP32** com sensores **DHT11** medem a temperatura de uma estufa e disponibilizam-na como servidores CoAP. Um **Raspberry Pi 400** atua como gateway: recolhe as leituras e expõe-nas agregadas num recurso `/sensors` em JSON. Um **dashboard de terminal** subscreve esse recurso e mostra o estado da estufa em tempo real.

Além do protótipo, o projeto mede experimentalmente:

- **Latência (RTT)**: ESP32 vs. Raspberry Pi
- **Eficiência**: polling periódico vs. CoAP Observe
- **Fiabilidade**: retransmissões de mensagens CON e recuperação de falhas

---

## Arquitetura

```mermaid
flowchart LR
    subgraph Estufa
        D1[DHT11] --> M2["ESP32 M2 (D1)<br/>servidor CoAP<br/>/temperature"]
        D2[DHT11] --> M1["ESP32 M1 (FA)<br/>servidor CoAP + Observe<br/>/temperature"]
    end

    M2 -- "Polling · GET a cada 3 s" --> GW
    M1 -- "Observe · alteração + HB 15 s" --> GW

    GW["Raspberry Pi 400<br/>Gateway<br/>/sensors (JSON, observável)"]

    GW -- "CoAP Observe" --> PC1["Dashboard"]
    GW -- "CoAP Observe" --> PC2["Dashboard"]
```

Todos os dispositivos estão na mesma rede Wi-Fi (hotspot).

| Componente | Papel | Ficheiro |
|---|---|---|
| **ESP32 M1 (FA)** | Servidor CoAP com **Observe** (RFC 7641): notifica quando o valor muda ou a cada 15 s (*heartbeat*), com Max-Age de 40 s, até 4 observadores e retransmissão de CON com backoff exponencial | [`src/server/ESP32_M1.ino`](src/server/ESP32_M1.ino) |
| **ESP32 M2 (D1)** | Servidor CoAP simples, sem Observe: responde a GET e é consultado por **polling** | [`src/server/ESP32_M2.ino`](src/server/ESP32_M2.ino) |
| **Gateway** (Raspberry Pi) | Cliente CoAP para os ESP32 e servidor CoAP para os dashboards (`GET /sensors`). Tenta Observe e, se não for suportado, recorre a polling | [`src/gateway/gateway.py`](src/gateway/gateway.py) |
| **Dashboard** | Interface de terminal (Rich) que subscreve `/sensors` com Observe = 0 | [`src/client/client.py`](src/client/client.py) |
| **ESP32 simulado** | Servidor `/temperature` falso para testar sem hardware | [`src/server/fake_esp.py`](src/server/fake_esp.py) |

---

## O protocolo CoAP em 30 segundos

| Tipo | Significado |
|---|---|
| `CON` | Confirmável: exige ACK e é retransmitido se o ACK não chegar |
| `NON` | Não confirmável: sem ACK obrigatório |
| `ACK` | Confirmação de receção |
| `RST` | Rejeição por falta de contexto |

Os métodos seguem o modelo REST: `GET`, `POST`, `PUT` e `DELETE`. O **método** indica a operação e o **tipo** indica a confirmação ou o controlo. Um `GET` com a opção `Observe: 0` cria uma **subscrição**.

```
Confirmável                        Não confirmável
Cliente           Servidor         Cliente           Servidor
  │── CON · GET ────▶│               │── NON · GET ────▶│
  │◀─ ACK · 2.05 ────│               │◀─ NON · 2.05 ────│
  (resposta imediata: ACK + dados)   (sem ACK obrigatório)
```

---

## Como executar

### Requisitos

- Python **3.11+**
- Arduino IDE com suporte para ESP32 e as bibliotecas `coap-simple` e `DHT`
- 2× ESP32 + 2× DHT11 (sinal de dados no **GPIO 4**)
- Raspberry Pi (ou qualquer máquina com Python) para o gateway

```bash
python -m pip install -r requirements.txt
```

### 1. Firmware dos ESP32

1. Abrir `ESP32_M1.ino` ou `ESP32_M2.ino` no Arduino IDE.
2. Preencher `ssid` e `password` com os dados da rede Wi-Fi.
3. Compilar, carregar e abrir o monitor série a **115200 baud** para ver o IP.

Teste rápido:

```bash
aiocoap-client coap://<IP_DO_ESP32>/temperature
```

### 2. Gateway (Raspberry Pi)

```bash
python src/gateway/gateway.py \
    --sensor estufa-1=coap://<IP_M2>/temperature \
    --sensor estufa-2=coap://<IP_M1>/temperature
```

| Opção | Por defeito | Descrição |
|---|---|---|
| `--sensor ID=URI` | obrigatório | Um por ESP32 (pode repetir-se) |
| `--poll` | `3` s | Intervalo de polling se o ESP não suportar Observe |
| `--observe-retry` | `60` s | Em polling, de quanto em quanto tempo volta a tentar Observe |
| `--silence` | `30` s | Silêncio máximo numa subscrição sem Max-Age |
| `--heartbeat` | `5` s | Batimento enviado aos dashboards |
| `--stats` | `60` s | Intervalo das estatísticas no log |
| `--bind` / `--port` | todos / `5683` | Endereço e porta de escuta |

### 3. Dashboard

```bash
python src/client/client.py --gateway <IP_DO_GATEWAY>
python src/client/client.py --demo        # dados simulados, sem rede
```

Opções: `--lo` / `--hi` definem os limites térmicos (18 °C e 28 °C por defeito) e `--timeout` define a espera máxima entre notificações (15 s por defeito).

Teclas: `1` `2` `3` ou `←` `→` para Estufa, Gráficos e Eventos · `J` `K` ou `↑` `↓` para navegar nos eventos · `R` para os eventos recentes · `Q` para sair.

### Sem hardware

```bash
python src/server/fake_esp.py --port 5690                 # com Observe
python src/server/fake_esp.py --port 5691 --no-observe    # só polling
python src/gateway/gateway.py \
    --sensor estufa-1=coap://127.0.0.1:5690/temperature \
    --sensor estufa-2=coap://127.0.0.1:5691/temperature
python src/client/client.py --gateway 127.0.0.1
```

---

## Metodologia experimental

| Experiência | Configuração |
|---|---|
| **ESP32 vs. Raspberry Pi** | 30 GETs `CON` por execução · 3 execuções por dispositivo (M2, M1, Raspberry) = **270 pedidos** · 1 s entre pedidos · RTT: mediana e p95 |
| **Polling vs. Observe** | 3 capturas Wireshark de ~120 s · Polling (M2): GET a cada 3 s · Observe (M1): alteração + HB de 15 s · mensagens e bytes |
| **Falha e recuperação** | Capturas Wireshark · retransmissões reais e picos de RTT · taxa de sucesso |

Para repetir as medições de RTT:

```bash
python metering/rtt/teste_rtt.py --ip <IP_DO_DISPOSITIVO> --n 30 --csv resultados.csv
```

> O script não substitui ficheiros existentes. Use um nome de CSV diferente em cada execução.

---

## Resultados

### ESP32 vs. Raspberry Pi: RTT

90 pedidos por dispositivo (3 execuções × 30).

| Dispositivo | Mediana | p95 | Máximo |
|---|---:|---:|---:|
| ESP32 M2 (D1) | **8,1 ms** | 47,1 ms | 69,8 ms |
| ESP32 M1 (FA) | **8,1 ms** | 116,8 ms | 2152,5 ms |
| Raspberry Pi | **11,1 ms** | 108,5 ms | 2121,1 ms |

- **270/270** pedidos com sucesso
- Um pico de ≈2,1 s no M1 e outro no Raspberry, provavelmente a 1.ª retransmissão (`ACK_TIMEOUT` = 2 s)

### 📉 Polling vs. Observe

Média de mensagens CoAP por captura:

| Modo | Mensagens | Bytes CoAP |
|---|---:|---:|
| Polling (M2, GET a cada 3 s) | 79,3 | 1312 |
| Observe (M1, HB 15 s) | **19,0** | **232** |
| **Redução** | **−76,1%** | **−82,3%** |

> Os bytes contam a camada CoAP (cabeçalho, opções e payload). Contando as tramas completas no Wireshark, a redução é de −77,8%.

### Retransmissões observadas (Wireshark)

**4 retransmissões**, todas na captura 2:

| MID | Sentido | Retransmissões | Detalhe |
|---|---|---:|---|
| 711 | gateway → M2 | 1 | retry após 2,37 s |
| 729 | gateway → M2 | 1 | retry após 2,38 s |
| 745 | gateway → dashboard | 2 | 1.º retry após 2,17 s, 2.º após mais 4,34 s (backoff ×2), ACK 0,07 s depois |

Os dados em bruto estão em [`metering/`](metering): CSVs de RTT em `metering/rtt/` e capturas `demo_coap1-3.pcap`.

---

## Conclusões

- **Desempenho:** mediana de 8,1 ms (ESP32) e 11,1 ms (Raspberry); p95 até 117 ms.
- **Eficiência:** o Observe usou **76% menos mensagens** do que o polling a cada 3 s.
- **Fiabilidade:** 270/270 pedidos com sucesso; as retransmissões CON recuperaram as perdas.

> No protótipo, o CoAP equilibra baixo overhead e fiabilidade configurável na monitorização IoT.

### Limitações

- 30 pedidos por execução
- Uma só rede Wi-Fi (hotspot), sem perdas induzidas
- Sem DTLS
- Só leitura (GET/Observe), sem POST, PUT ou DELETE
- Polling (M2) e Observe (M1) medidos em dispositivos diferentes

---

## Estrutura do repositório

```
coap/
├── src/
│   ├── server/
│   │   ├── ESP32_M1.ino      # ESP32 com Observe (RFC 7641)
│   │   ├── ESP32_M2.ino      # ESP32 consultado por polling
│   │   └── fake_esp.py       # ESP32 simulado
│   ├── gateway/
│   │   └── gateway.py        # Raspberry Pi: ESP32 → /sensors (JSON)
│   └── client/
│       └── client.py         # Dashboard de terminal (Rich)
├── metering/
│   ├── demo_coap{1,2,3}.pcap # Capturas Wireshark (polling vs. Observe)
│   └── rtt/
│       ├── teste_rtt.py      # Script de medição de RTT
│       ├── esp32_0{1..6}.csv # 01–03: M2 · 04–06: M1
│       └── rasp_0{1..3}.csv
├── requirements.txt
└── LICENSE
```

---

## Ferramentas

[aiocoap](https://github.com/chrysn/aiocoap) · [coap-simple](https://github.com/hirotakaster/CoAP-simple-library) (ESP32) · [Rich](https://github.com/Textualize/rich) · [Wireshark](https://www.wireshark.org/) · DHT11

## Referências

- [RFC 7252: The Constrained Application Protocol (CoAP)](https://www.rfc-editor.org/rfc/rfc7252)
- [RFC 7641: Observing Resources in CoAP](https://www.rfc-editor.org/rfc/rfc7641)

## Autoria

**Alessandra Delgado** (M16329) · **Benedita Rodrigues** (M16830)
Universidade da Beira Interior

## Licença

Distribuído sob a licença **GNU GPL v3.0**. Ver [`LICENSE`](LICENSE).