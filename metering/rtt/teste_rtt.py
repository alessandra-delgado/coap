"""
Teste experimental de latência do protocolo CoAP.

Objetivo:
    Avaliar o desempenho da comunicação CoAP em dispositivos
    com diferentes capacidades computacionais (ESP32 e Raspberry Pi).

Funcionamento:
    Envia pedidos GET confirmáveis (CON) ao recurso /temperature,
    mede o RTT e guarda os resultados num ficheiro CSV.

Comando de execução:
    python teste_rtt.py --ip IP_DISPOSITIVO --n 30 --csv resultados.csv

Argumentos:
    --ip  : Endereço IPv4 do dispositivo a testar.
    --n   : Número de pedidos GET (30 por defeito).
    --csv : Nome do ficheiro CSV onde são guardados os resultados.

Nota:
    Substituir o endereço IP pelo do dispositivo a testar.
    Utilizar um nome de ficheiro CSV diferente em cada repetição,
    uma vez que o programa não permite substituir ficheiros existentes.
"""

import argparse
import asyncio
import csv
import ipaddress
import statistics
import time
import aiocoap


async def main(args):
    # Criação do contexto do cliente CoAP.
    ctx = await aiocoap.Context.create_client_context()

    # URI do recurso disponibilizado pelo servidor CoAP.
    uri = f'coap://{args.ip}/temperature'

    # Lista dos valores de RTT dos pedidos bem-sucedidos.
    values = []

    try:
        # Criação do ficheiro CSV em modo exclusivo ('x'),
        # impedindo a substituição de resultados anteriores.
        with open(args.csv, 'x', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)

            # Cabeçalho das colunas do ficheiro CSV.
            writer.writerow([
                'pedido',
                'rtt_ms',
                'payload_bytes',
                'payload',
                'estado'
            ])

            # Envio sequencial dos pedidos CoAP.
            for i in range(1, args.n + 1):

                # Criação de um pedido GET confirmável (CON).
                # Este tipo de mensagem exige confirmação de receção
                # e permite retransmissões em caso de ausência de ACK.
                msg = aiocoap.Message(
                    code=aiocoap.GET,
                    mtype=aiocoap.CON,
                    uri=uri
                )

                # Registo do instante inicial da medição.
                # perf_counter() permite medir intervalos de tempo
                # com elevada resolução.
                start = time.perf_counter()

                try:
                    # Envio do pedido e espera pela resposta.
                    # O tempo máximo de espera é de 5 segundos.
                    response = await asyncio.wait_for(
                        ctx.request(msg).response,
                        timeout=5
                    )

                    # Cálculo do RTT (Round-Trip Time):
                    # tempo entre o envio do pedido e a receção
                    # da resposta, convertido para milissegundos.
                    rtt = (time.perf_counter() - start) * 1000

                    # Verificação do código de resposta CoAP.
                    # 2.05 Content indica que o conteúdo foi devolvido.
                    if response.code != aiocoap.CONTENT:
                        raise ValueError(f'CoAP {response.code}')

                    # Descodificação do payload recebido em texto ASCII.
                    payload = response.payload.decode('ascii')

                    # Verificação de que o payload pode ser
                    # interpretado como um valor numérico.
                    float(payload)

                    # Armazenamento do RTT do pedido bem-sucedido.
                    values.append(rtt)

                    # Registo dos resultados no ficheiro CSV.
                    writer.writerow([
                        i,
                        f'{rtt:.3f}',
                        len(response.payload),
                        payload,
                        'OK'
                    ])

                    # Apresentação dos resultados no terminal.
                    print(
                        f'{i:02d}: {rtt:.3f} ms | '
                        f'{len(response.payload)} bytes | {payload}'
                    )

                except Exception as exc:
                    # Registo de falhas de comunicação ou de validação.
                    # Os pedidos falhados não são incluídos nos
                    # cálculos estatísticos dos valores de RTT.
                    writer.writerow([
                        i,
                        '',
                        '',
                        '',
                        f'{type(exc).__name__}: {exc}'
                    ])

                    print(
                        f'{i:02d}: falha '
                        f'({type(exc).__name__}: {exc})'
                    )

                # Escrita imediata dos dados no ficheiro,
                # reduzindo o risco de perda de resultados.
                f.flush()

                # Intervalo de espera de 1 segundo entre pedidos,
                # evitando o envio contínuo de mensagens.
                if i < args.n:
                    await asyncio.sleep(1)

    finally:
        # Encerramento do contexto CoAP e libertação dos recursos,
        # mesmo que ocorra uma exceção durante a experiência.
        await ctx.shutdown()

    # Apresentação do número de pedidos bem-sucedidos.
    print(f'Sucessos: {len(values)}/{args.n}')

    # Cálculo das estatísticas dos pedidos bem-sucedidos.
    if values:
        print(
            f'Media: {statistics.mean(values):.3f} ms | '
            f'Mediana: {statistics.median(values):.3f} ms'
        )


# Ponto de entrada do programa.
if __name__ == '__main__':

    # Configuração dos argumentos da linha de comandos.
    parser = argparse.ArgumentParser()

    # Endereço IPv4 do servidor CoAP a testar.
    parser.add_argument(
        '--ip',
        required=True,
        type=ipaddress.IPv4Address
    )

    # Número de pedidos a realizar (30 por defeito).
    parser.add_argument('--n', type=int, default=30)

    # Nome ou caminho do ficheiro CSV de resultados.
    parser.add_argument('--csv', required=True)

    # Leitura dos argumentos fornecidos pelo utilizador.
    args = parser.parse_args()

    # Validação do número de pedidos.
    if args.n <= 0:
        parser.error('--n deve ser positivo')

    try:
        # Execução assíncrona do teste.
        asyncio.run(main(args))

    except FileExistsError:
        # Proteção contra a substituição de resultados anteriores.
        parser.exit(
            1,
            'O CSV ja existe. Escolhe outro nome para nao perder dados.\n'
        )

    except KeyboardInterrupt:
        # Permite interromper manualmente o teste com Ctrl+C.
        pass