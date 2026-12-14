/*
 * Estufa inteligente — ESP32 M2 (Polling)
 *
 * Servidor CoAP que disponibiliza a temperatura do sensor DHT11
 * através do recurso /temperature, na porta UDP 5683.
 * O gateway consulta este recurso através de pedidos GET periódicos.
 * A leitura local do sensor é independente dos pedidos recebidos.
 *
 * Dependências: suporte ESP32 para Arduino, coap-simple e DHT.
 * Configuração: preencher o SSID e a palavra-passe da rede Wi-Fi.
 * Execução: abrir este sketch no Arduino IDE, selecionar a placa ESP32
 * e a porta série correspondentes, compilar e carregar o programa.
 * Abrir o monitor série a 115200 baud para consultar o endereço IP.
 */

#include <WiFi.h>
#include <WiFiUdp.h>
#include <coap-simple.h>
#include <DHT.h>

// Configuração do sensor DHT11 e identificação do dispositivo M2.
#define DHTPIN 4
#define DHTTYPE DHT11
#define DEVICE_ID 2

// Credenciais da rede Wi-Fi (preencher antes de carregar o programa).
const char* ssid = "NOME_DA_REDE";
const char* password = "PALAVRA_PASSE";

// Inicialização do sensor e do transporte UDP utilizado pelo CoAP.
// A instância CoAP utiliza um buffer de 512 bytes.
DHT dht(DHTPIN, DHTTYPE);
WiFiUDP udp;
Coap coap(udp, 512);

// Última temperatura adquirida (NAN indica ausência de leitura válida).
// O intervalo de aquisição local é de 2500 ms (2,5 segundos).
float temperatura = NAN;
unsigned long ultimaLeitura = 0;
const unsigned long intervalo = 2500;

// Função chamada quando chega um pedido ao recurso /temperature.
// Recebe o pacote CoAP e o endereço IP e a porta UDP do cliente.
void callback_temperature(CoapPacket &packet,
                          IPAddress ip, int port) {

  char resposta[64];
  COAP_RESPONSE_CODE codigo;

  // Apenas o método GET é suportado (4.05 Method Not Allowed).
  if (packet.code != COAP_GET) {
    strcpy(resposta, "Metodo nao permitido");
    codigo = COAP_METHOD_NOT_ALLOWED;

  // Se a última leitura for inválida, devolver 5.03 Service Unavailable.
  } else if (isnan(temperatura)) {
    strcpy(resposta, "Sensor indisponivel");
    codigo = COAP_SERVICE_UNAVAILABLE;

  // Devolver a última leitura em texto, com duas casas decimais.
  // O código 2.05 Content indica que o conteúdo foi disponibilizado.
  } else {
    snprintf(resposta, sizeof(resposta),
             "%.2f", temperatura);
    codigo = COAP_CONTENT;
  }

  // Enviar a resposta ao cliente, utilizando o MID e o token do pedido.
  // O token permite ao cliente associar a resposta ao pedido original.
  // O formato do conteúdo é texto simples (text/plain).
  coap.sendResponse(
    ip,
    port,
    packet.messageid,
    resposta,
    strlen(resposta),
    codigo,
    COAP_TEXT_PLAIN,
    packet.token,
    packet.tokenlen
  );

  // Apresentar informação de diagnóstico no monitor série.
  Serial.print("Pedido CoAP recebido de: ");
  Serial.println(ip);

  Serial.print("Resposta: ");
  Serial.println(resposta);
}

// Callback de respostas CoAP registado na biblioteca.
// Não possui lógica adicional neste servidor.
void callback_response(CoapPacket &packet,
                       IPAddress ip, int port) {
}

// Configuração inicial, executada uma vez após o arranque do ESP32.
void setup() {
  Serial.begin(115200);
  dht.begin();

  // Desativar a poupança de energia Wi-Fi para reduzir possíveis atrasos
  // associados ao modo de suspensão. Ligar como estação à rede existente.
  WiFi.setSleep(false);  
  WiFi.mode(WIFI_STA);
  WiFi.begin(ssid, password);

  Serial.println("A ligar ao Wi-Fi...");

  // Aguardar pela ligação Wi-Fi. Este ciclo não tem timeout definido.
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }

  Serial.println("\nWi-Fi ligado!");

  // Mostrar a identificação do dispositivo e o IP atribuído pela rede.
  Serial.print("ESP32 numero: ");
  Serial.println(DEVICE_ID);

  Serial.print("Endereco IP: ");
  Serial.println(WiFi.localIP());

  // Registar o recurso /temperature e o callback de respostas.
  // Este sketch não implementa subscrições Observe.
  coap.server(callback_temperature, "temperature");
  coap.response(callback_response);

  // Iniciar o servidor CoAP na porta UDP 5683.
  coap.start(5683);

  Serial.println("Servidor CoAP iniciado.");
  Serial.println("Porta UDP: 5683");
  Serial.println("Recurso: /temperature");
}

// Ciclo principal, executado continuamente após a configuração inicial.
void loop() {

  // Processar as mensagens CoAP recebidas e chamar os callbacks registados.
  coap.loop();

  // Atualizar a temperatura a cada 2,5 segundos com millis(), sem impor
  // uma espera de 2,5 segundos que bloquearia o processamento CoAP.
  // A aquisição local não depende da chegada de pedidos GET.
  if (millis() - ultimaLeitura >= intervalo) {

    ultimaLeitura = millis();
    temperatura = dht.readTemperature();

    // Verificar se a leitura falhou e apresentar o resultado no monitor série.
    if (isnan(temperatura)) {
      Serial.println("Falha ao ler o DHT11.");
    } else {
      Serial.print(" M2 - ");
      Serial.print("Temperatura: ");
      Serial.print(temperatura, 2);
      Serial.println(" C");
    }
  }

  // Pequena pausa antes da próxima iteração do ciclo principal.
  delay(1);
}
