/*
 * ESP32 M1 — servidor CoAP com Observe e sensor DHT11
 * Projeto: monitorização distribuída de temperatura numa estufa.
 *
 * Dependências: suporte Arduino para ESP32, WiFi, WiFiUdp,
 * coap-simple e biblioteca DHT (DHT.h).
 *
 * Execução no Arduino IDE:
 *  1. Instalar as dependências e selecionar a placa ESP32 e a porta série.
 *  2. Ligar o sinal de dados do DHT11 ao GPIO 4 e alimentar o sensor
 *     de acordo com as especificações do módulo utilizado.
 *  3. Preencher o nome e a palavra-passe da rede Wi-Fi abaixo.
 *  4. Compilar e carregar o sketch; abrir o monitor série a 115200 baud.
 *  5. Consultar o endereço IP apresentado no monitor série.
 *
 * Interface CoAP: UDP, porta 5683, recurso /temperature.
 * Exemplo de consulta (substituir o IP pelo endereço do ESP32):
 *   aiocoap-client coap://192.168.1.50/temperature
 *
 * Funcionamento:
 *  - Aquisição local da temperatura a cada 2,5 s.
 *  - GET simples devolve o último valor armazenado.
 *  - GET com Observe=0 regista uma subscrição (até quatro observadores).
 *  - GET com Observe=1 cancela a subscrição correspondente.
 *  - Notificações quando o valor muda ou após 15 s sem notificar,
 *    verificadas no ciclo de leitura do sensor.
 *  - A próxima notificação é CON se passaram pelo menos 15 s desde
 *    o último CON (ou registo) e não existe um ACK pendente;
 *    caso contrário é NON.
 *  - As notificações de conteúdo incluem Max-Age=40 s.
 *  - CON sem ACK é retransmitido com espera crescente e até quatro
 *    retransmissões; se continuar sem ACK, o observador é removido.
 *
 * A gestão de observadores e a codificação das notificações são
 * implementadas no sketch, com base nos RFC 7252 e RFC 7641.
 * Não se assume conformidade integral: o timeout inicial é fixo
 * e o callback de respostas trata ACK, não RST explicitamente.
 */
#include <WiFi.h>
#include <WiFiUdp.h>
#include <coap-simple.h>
#include <DHT.h>

// Configuração do sensor e identificador apresentado no monitor série.
// O DEVICE_ID original é mantido, embora o ficheiro corresponda ao M1.
#define DHTPIN 4
#define DHTTYPE DHT11
#define DEVICE_ID 2

// Credenciais da rede: preencher localmente antes de carregar o firmware.
const char* ssid = "NOME_DA_REDE";
const char* password = "PALAVRA_PASSE";

// ---------- Tempos ----------
const unsigned long INTERVALO_LEITURA = 2500;  // ms
const unsigned long HEARTBEAT = 15000;         // ms: intervalo de batimento e seleção de CON
const uint32_t MAX_AGE = 40;                   // s: validade anunciada do conteúdo
const uint8_t FALHAS_MAX = 3;                  // leituras NaN seguidas até "indisponível"
const unsigned long ACK_TIMEOUT = 2000;        // ms, duplica a cada retransmissão
const uint8_t MAX_RETX = 4;                    // máximo de retransmissões de cada CON

// ---------- CoAP em bruto ----------
// Valores numéricos dos tipos de mensagem, códigos e opções usados
// na construção manual de datagramas CoAP.
const uint8_t T_CON = 0, T_NON = 1, T_ACK = 2;
const uint8_t C_CONTENT = 0x45;      // 2.05
const uint8_t C_UNAVAILABLE = 0xA3;  // 5.03
const uint16_t OPT_OBSERVE = 6, OPT_CONTENT_FORMAT = 12, OPT_MAX_AGE = 14;

// Inicialização do sensor, do transporte UDP e do servidor CoAP.
// O segundo argumento de Coap define o tamanho do buffer da biblioteca.
DHT dht(DHTPIN, DHTTYPE);
WiFiUDP udp;
Coap coap(udp, 512);

const char* recurso = "temperature";

// Última temperatura adquirida e contadores de falhas e de tempo.
// NAN representa a ausência de uma leitura válida.
float temperatura = NAN;
uint8_t falhas = 0;
unsigned long ultimaLeitura = 0;
unsigned long ultimaNotificacao = 0;

uint32_t seqObserve = 2;   // nº de sequência Observe (24 bits), sobe a cada notificação
// Contador de Message IDs das mensagens construídas pelo sketch.
// Cada retransmissão reutiliza o MID original, em vez de incrementar o contador.
uint16_t proximoMsgId = 1;

// Estado individual de uma subscrição: endereço, porta, token e último CON.
// O buffer conserva o datagrama original para eventual retransmissão.
struct Observador {
  bool ativo = false;
  IPAddress ip;
  uint16_t porta = 0;
  uint8_t token[8];
  uint8_t tokenLen = 0;
  unsigned long ultimoCon = 0;
  // CON à espera de ACK
  bool aguardaAck = false;
  uint16_t msgId = 0;
  uint8_t tentativas = 0;
  unsigned long enviadoEm = 0;
  uint8_t buf[64];
  size_t len = 0;
};

// Tabela de observadores com capacidade fixa, adequada ao protótipo.
const int MAX_OBS = 4;
Observador obs[MAX_OBS];

// ---------- Codificação de mensagens ----------
// Codifica inteiros sem sinal em ordem de rede (big-endian),
// sem bytes zero à esquerda. O valor zero usa zero bytes.
size_t uintBytes(uint32_t v, uint8_t* out) {  // big-endian, nº mínimo de bytes
  uint8_t n = 0, tmp[4];
  while (v) { tmp[n++] = v & 0xFF; v >>= 8; }
  for (uint8_t i = 0; i < n; i++) out[i] = tmp[n - 1 - i];
  return n;
}

// Só usamos as opções 6, 12 e 14 (delta < 13, valor < 13 bytes)
// Escreve o cabeçalho de uma opção CoAP e o respetivo valor.
// O delta é calculado em relação à opção anterior, em ordem crescente.
size_t opcao(uint8_t* p, uint16_t& anterior, uint16_t num, uint32_t valor) {
  uint8_t v[4];
  size_t n = uintBytes(valor, v);
  p[0] = ((num - anterior) << 4) | n;
  memcpy(p + 1, v, n);
  anterior = num;
  return 1 + n;
}

// Constrói o datagrama CoAP: cabeçalho, MID, token, opções e payload.
// O chamador fornece o buffer; esta função destina-se aos payloads curtos do protótipo.
size_t montar(uint8_t* buf, uint8_t tipo, uint8_t codigo, uint16_t msgId,
              const uint8_t* token, uint8_t tokenLen,
              bool comObserve, const char* payload) {
  size_t i = 0;
  buf[i++] = 0x40 | (tipo << 4) | tokenLen;  // versão 1
  buf[i++] = codigo;
  buf[i++] = msgId >> 8;
  buf[i++] = msgId & 0xFF;
  memcpy(buf + i, token, tokenLen);
  i += tokenLen;

  // As opções são codificadas pela ordem numérica Observe, Content-Format e Max-Age.
  uint16_t ant = 0;
  if (comObserve) i += opcao(buf + i, ant, OPT_OBSERVE, seqObserve);
  i += opcao(buf + i, ant, OPT_CONTENT_FORMAT, 0);  // text/plain
  if (codigo == C_CONTENT) i += opcao(buf + i, ant, OPT_MAX_AGE, MAX_AGE);

  // O marcador 0xFF separa as opções do payload quando existe conteúdo.
  size_t plen = strlen(payload);
  if (plen) {
    buf[i++] = 0xFF;
    memcpy(buf + i, payload, plen);
    i += plen;
  }
  return i;
}

// Envia o datagrama construído através do socket UDP do servidor.
void enviar(IPAddress ip, uint16_t porta, const uint8_t* buf, size_t len) {
  udp.beginPacket(ip, porta);  // mesmo socket do servidor -> sai da porta 5683
  udp.write(buf, len);
  udp.endPacket();
}

// Procura a opção Observe no pedido e descodifica o seu valor.
bool lerObserve(CoapPacket& p, uint32_t& valor) {
  for (uint8_t i = 0; i < p.optionnum; i++) {
    if (p.options[i].number == OPT_OBSERVE) {
      valor = 0;
      for (uint8_t b = 0; b < p.options[i].length; b++)
        valor = (valor << 8) | p.options[i].buffer[b];
      return true;
    }
  }
  return false;
}

// ---------- Gestão de observadores ----------
// Pesquisa uma subscrição ativa pelo endereço IP e porta do cliente.
int procurar(IPAddress ip, uint16_t porta) {
  for (int i = 0; i < MAX_OBS; i++)
    if (obs[i].ativo && obs[i].ip == ip && obs[i].porta == porta) return i;
  return -1;
}

// Reutiliza a entrada do mesmo cliente ou procura uma vaga livre.
// Devolve -1 quando a tabela está cheia; reinicia o estado ao registar.
int registar(IPAddress ip, uint16_t porta, const uint8_t* token, uint8_t tokenLen) {
  int i = procurar(ip, porta);  // política deste sketch: uma entrada por IP e porta
  if (i < 0)
    for (int k = 0; k < MAX_OBS; k++)
      if (!obs[k].ativo) { i = k; break; }
  if (i < 0) return -1;

  obs[i] = Observador();
  obs[i].ativo = true;
  obs[i].ip = ip;
  obs[i].porta = porta;
  obs[i].tokenLen = tokenLen;
  memcpy(obs[i].token, token, tokenLen);
  obs[i].ultimoCon = millis();
  return i;
}

// Cancela apenas a entrada cujo endereço, porta e token correspondem.
void remover(IPAddress ip, uint16_t porta, const uint8_t* token, uint8_t tokenLen) {
  int i = procurar(ip, porta);
  if (i >= 0 && obs[i].tokenLen == tokenLen &&
      memcmp(obs[i].token, token, tokenLen) == 0) {
    obs[i].ativo = false;
    Serial.println("[OBSERVE] Subscricao cancelada pelo cliente.");
  }
}

// Envia a temperatura atual a todos os observadores
void notificar() {
  char txt[16];
  snprintf(txt, sizeof(txt), "%.2f", temperatura);
  // Incrementa a sequência Observe, mantendo-a dentro de 24 bits.
  seqObserve = (seqObserve + 1) & 0xFFFFFF;

  int n = 0;
  for (int i = 0; i < MAX_OBS; i++) {
    Observador& o = obs[i];
    if (!o.ativo) continue;
    n++;

    // Seleciona CON apenas se não houver confirmação pendente e o intervalo
    // mínimo desde o último CON tiver decorrido. Caso contrário, envia NON.
    if (!o.aguardaAck && millis() - o.ultimoCon >= HEARTBEAT) {
      // CON: serve para confirmar que o cliente ainda existe
      // Guarda o datagrama CON para que um eventual reenvio seja idêntico.
      o.msgId = proximoMsgId++;
      o.len = montar(o.buf, T_CON, C_CONTENT, o.msgId, o.token, o.tokenLen, true, txt);
      o.aguardaAck = true;
      o.tentativas = 0;
      o.enviadoEm = o.ultimoCon = millis();
      enviar(o.ip, o.porta, o.buf, o.len);
    } else {
      uint8_t buf[64];
      size_t len = montar(buf, T_NON, C_CONTENT, proximoMsgId++, o.token, o.tokenLen, true, txt);
      enviar(o.ip, o.porta, buf, len);
    }
  }
  // Atualiza o instante do último ciclo de notificação, mesmo sem observadores ativos.
  ultimaNotificacao = millis();

  if (n) {
    Serial.printf("[OBSERVE] Notificacao #%lu: %s C | observadores: %d\n",
                  (unsigned long)seqObserve, txt, n);
  }
}

// Sensor deixou de responder: notificação de erro termina as subscrições
// Comunica indisponibilidade (5.03) sem a opção Observe e desativa
// as subscrições existentes; os clientes terão de voltar a subscrever.
void terminarObservacoes(const char* motivo) {
  for (int i = 0; i < MAX_OBS; i++) {
    Observador& o = obs[i];
    if (!o.ativo) continue;
    uint8_t buf[64];
    size_t len = montar(buf, T_NON, C_UNAVAILABLE, proximoMsgId++, o.token, o.tokenLen, false, motivo);
    enviar(o.ip, o.porta, buf, len);
    o.ativo = false;
  }
}

// Retransmite CONs sem ACK; desiste e remove o observador ao fim de MAX_RETX
// Verifica em cada ciclo os CON pendentes. O timeout inicial fixo de 2 s
// duplica após cada retransmissão (2, 4, 8 e 16 s entre envios).
// Após o quarto reenvio, espera mais 32 s antes de remover o observador
// se não tiver recebido ACK. Os tempos são nominais.
void retransmitir() {
  for (int i = 0; i < MAX_OBS; i++) {
    Observador& o = obs[i];
    if (!o.ativo || !o.aguardaAck) continue;
    if (millis() - o.enviadoEm < (ACK_TIMEOUT << o.tentativas)) continue;

    if (o.tentativas >= MAX_RETX) {
      o.ativo = false;
      Serial.print("[OBSERVE] Sem ACK, observador removido: ");
      Serial.println(o.ip);
      continue;
    }
    // Reenvia o mesmo buffer com o mesmo MID, token e conteúdo.
    o.tentativas++;
    o.enviadoEm = millis();
    enviar(o.ip, o.porta, o.buf, o.len);
  }
}

// ---------- Callbacks CoAP ----------
// Processa pedidos dirigidos a /temperature: GET simples, registo
// ou cancelamento de Observe e respostas de erro.
void callback_temperature(CoapPacket& packet, IPAddress ip, int port) {
  uint32_t valorObserve = 0;
  bool temObserve = lerObserve(packet, valorObserve);

  // O recurso só aceita GET; outros métodos recebem 4.05 Method Not Allowed.
  if (packet.code != COAP_GET) {
    const char* r = "Metodo nao permitido";
    coap.sendResponse(ip, port, packet.messageid, r, strlen(r),
                      COAP_METHOD_NOT_ALLOWED, COAP_TEXT_PLAIN,
                      packet.token, packet.tokenlen);
    return;
  }

  // Observe=1 pede o cancelamento da subscrição identificada pelo token.
  if (temObserve && valorObserve == 1)
    remover(ip, port, packet.token, packet.tokenlen);

  // Sem uma leitura válida, responde com 5.03 Service Unavailable.
  if (isnan(temperatura)) {
    const char* r = "Sensor indisponivel";
    coap.sendResponse(ip, port, packet.messageid, r, strlen(r),
                      COAP_SERVICE_UNAVAILABLE, COAP_TEXT_PLAIN,
                      packet.token, packet.tokenlen);
    return;
  }

  char txt[16];
  snprintf(txt, sizeof(txt), "%.2f", temperatura);

  // Observe=0 solicita o registo de uma subscrição.
  if (temObserve && valorObserve == 0) {
    if (registar(ip, port, packet.token, packet.tokenlen) >= 0) {
      // Resposta inicial com Observe + Max-Age (piggyback no ACK se o pedido for CON)
      bool con = packet.type == T_CON;
      uint8_t buf[64];
      size_t len = montar(buf, con ? T_ACK : T_NON, C_CONTENT,
                          con ? packet.messageid : proximoMsgId++,
                          packet.token, packet.tokenlen, true, txt);
      enviar(ip, port, buf, len);
      Serial.print("[OBSERVE] Subscricao de: ");
      Serial.println(ip);
      return;
    }
    // Lista cheia: responde sem Observe -> o cliente percebe e faz polling
    Serial.println("[OBSERVE] Lista cheia, resposta sem Observe.");
  }

  // GET normal, cancelamento ou falta de vagas: devolve a leitura sem Observe.
  coap.sendResponse(ip, port, packet.messageid, txt, strlen(txt),
                    COAP_CONTENT, COAP_TEXT_PLAIN,
                    packet.token, packet.tokenlen);
  Serial.print("[GET] Pedido de: ");
  Serial.println(ip);
}

// A biblioteca entrega aqui as mensagens do tipo ACK
// Confirma um CON pendente apenas quando o ACK tem o MID, IP e porta esperados.
// Não trata explicitamente mensagens RST.
void callback_response(CoapPacket& packet, IPAddress ip, int port) {
  if (packet.type != T_ACK) return;
  for (int i = 0; i < MAX_OBS; i++) {
    Observador& o = obs[i];
    if (o.ativo && o.aguardaAck && o.msgId == packet.messageid &&
        o.ip == ip && o.porta == port) {
      o.aguardaAck = false;
    }
  }
}

// ---------- Setup / loop ----------
// Configuração executada uma vez após o arranque do ESP32.
void setup() {
  Serial.begin(115200);
  dht.begin();

  // Modo estação: o ESP32 liga-se a uma rede existente e tenta reconectar-se.
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);         // desativa a poupança de energia Wi-Fi; não garante ausência de perdas
  WiFi.setAutoReconnect(true);
  WiFi.begin(ssid, password);

  Serial.println("A ligar ao Wi-Fi...");
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
  Serial.println("\nWi-Fi ligado!");
  Serial.print("ESP32 numero: ");
  Serial.println(DEVICE_ID);
  Serial.print("Endereco IP: ");
  Serial.println(WiFi.localIP());

  // Aguarda a estabilização inicial e obtém a primeira temperatura.
  delay(2000);
  temperatura = dht.readTemperature();

  // Regista o recurso e o callback de respostas, e inicia o servidor na porta UDP 5683.
  coap.server(callback_temperature, recurso);
  coap.response(callback_response);
  coap.start(5683);

  ultimaLeitura = ultimaNotificacao = millis();

  Serial.println("Servidor CoAP iniciado. Porta UDP: 5683");
  Serial.printf("Recurso: /temperature | Modo: OBSERVE | batimento %lus | Max-Age %lus\n",
                HEARTBEAT / 1000, (unsigned long)MAX_AGE);
}

// Ciclo principal: processa mensagens, verifica retransmissões e lê o DHT11.
void loop() {
  coap.loop();
  retransmitir();

  // A aquisição local é periódica e independente dos pedidos GET.
  if (millis() - ultimaLeitura >= INTERVALO_LEITURA) {
    ultimaLeitura = millis();
    float t = dht.readTemperature();

    // Mantém o último valor nas primeiras falhas consecutivas.
    // À terceira falha, marca o sensor indisponível e termina as observações.
    if (isnan(t)) {
      if (falhas < 255) falhas++;
      if (falhas < FALHAS_MAX) {
        Serial.println("Falha ao ler o DHT11 (mantem o ultimo valor).");
      } else if (falhas == FALHAS_MAX) {
        Serial.println("DHT11 indisponivel.");
        temperatura = NAN;
        terminarObservacoes("Sensor indisponivel");
      }
    } else {
      falhas = 0;
      // Compara a nova leitura com a anterior; considera mudança a partir de 0,05 °C
      // ou quando é recuperada uma leitura válida após indisponibilidade.
      bool mudou = isnan(temperatura) || fabsf(t - temperatura) >= 0.05f;
      temperatura = t;
      Serial.printf("M%d - Temperatura: %.2f C\n", DEVICE_ID, temperatura);

      // Notifica após mudança ou após o intervalo de silêncio, desde que a leitura seja válida.
      if (mudou || millis() - ultimaNotificacao >= HEARTBEAT) notificar();
    }
  }

  // Pequena pausa no ciclo principal.
  delay(1);
}