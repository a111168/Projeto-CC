import socket
import time

from protocols.subcontrol import (
    desempacotar_connack,
    empacotar_connect_sub,
    empacotar_subscribe,
    empacotar_unsubscribe,
    receber_mensagem,
    MSG_CONNACK,
)
from protocols.eventcast import desempacotar_publicacao, empacotar_ack, MSG_DELIVERY
from log import registar_publicacao


def _preparar_acoes(config):
    acoes = []
    for ordem, acao in enumerate(config.get('at', [])):
        try:
            instante = float(acao['_main'])
        except (KeyError, ValueError) as erro:
            raise ValueError(f"Instante de ação 'at' inválido: {acao}") from erro
        if instante < 0:
            raise ValueError(f"Instante de ação 'at' inválido: {instante}")

        tem_subscribe = 'subscribe' in acao
        tem_unsubscribe = 'unsubscribe' in acao
        if tem_subscribe == tem_unsubscribe:
            raise ValueError(f"Ação 'at' inválida: {acao}")
        if tem_subscribe:
            if 'qos' not in acao:
                raise ValueError(f"Ação subscribe sem qos: {acao}")
            qos = int(acao['qos'])
            if qos not in (1, 2):
                raise ValueError(f"QoS inválido na ação 'at': {qos}")
            acoes.append((instante, ordem, 'subscribe', acao['subscribe'], qos))
        else:
            acoes.append((instante, ordem, 'unsubscribe', acao['unsubscribe'], None))
    return sorted(acoes)


def iniciar(process_id, config):
    inicio = time.monotonic() #inicio do subscriber
    acoes = _preparar_acoes(config)
    broker_info = config.get('broker_control') #endereço do broker
    log_path = config['log'] #caminho do ficheiro log
    if not broker_info:
        print("[Erro Subscriber] broker_control não definido na configuração.")
        return

    broker_ip, broker_port_str = broker_info.split(':')
    broker_port = int(broker_port_str)

    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.bind(("0.0.0.0", 0))
    porta_udp_sub = udp_socket.getsockname()[1] #qual porta foi atribuida
    print(f"[Subscriber {process_id}] Porta UDP local: {porta_udp_sub}")

    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    
    try:
        print(f"[Subscriber {process_id}] A ligar ao Broker em {broker_ip}:{broker_port}...")
        client_socket.connect((broker_ip, broker_port))
        
        # 1. Enviar mensagem de ligação (CONNECT_SUB)
        msg_connect = empacotar_connect_sub(process_id, porta_udp_sub)
        client_socket.sendall(msg_connect)
        
        # 2. Receber a resposta (CONNACK) com a porta de dados UDP
        tipo, payload = receber_mensagem(client_socket)
        if tipo == MSG_CONNACK:
            porta_udp_broker = desempacotar_connack(payload)
            print(
                f"[Subscriber {process_id}] Sessão estabelecida "
                f"Porta UDP do Broker: {porta_udp_broker}"
            )
        else:
            raise ValueError(f"Resposta inesperada do Broker: tipo {tipo}")
        
        # 3. Enviar as subscrições iniciais lidas da configuração
        subscricoes = config.get('subscribe', [])
        for sub in subscricoes:
            topico = sub.get('_main', '')
            qos = sub.get('qos', '1')
            
            msg_sub = empacotar_subscribe(topico, int(qos))
            client_socket.sendall(msg_sub)
            print(f"[Subscriber {process_id}] Enviou subscrição: {topico} qos={qos}")

        proxima_acao = 0
        duration = float(config.get('duration', 45))
        print(f"[Subscriber {process_id}] À espera de publicações UDP...")
        publicacoes_recebidas = set() #esta estrutura vai permitir guardar elementos e verificar se algum é repetido
        while True:
            tempo_decorrido = time.monotonic() - inicio
            tempo_restante = duration - tempo_decorrido
            if tempo_restante <= 0:
                break
            while proxima_acao < len(acoes) and acoes[proxima_acao][0] <= tempo_decorrido:
                _, _, tipo_acao, topico, qos = acoes[proxima_acao]
                if tipo_acao == 'subscribe':
                    mensagem = empacotar_subscribe(topico, qos)
                    print(
                        f"[Subscriber {process_id}] Subscrição temporizada: "
                        f"{topico} qos={qos}"
                    )
                else:
                    mensagem = empacotar_unsubscribe(topico)
                    print(f"[Subscriber {process_id}] Cancelamento temporizado: {topico}")
                client_socket.sendall(mensagem)
                proxima_acao += 1

            timeout = min(1.0, tempo_restante)
            if proxima_acao < len(acoes):
                ate_acao = max(0.0, acoes[proxima_acao][0] - tempo_decorrido)
                timeout = min(timeout, ate_acao)
            udp_socket.settimeout(timeout)
            try:
                dados, endereco = udp_socket.recvfrom(65535) #recebe datagrama UDP do broker
                (
                    tipo,
                    qos,
                    seq_num,
                    message_id,
                    publisher_id,
                    topico,
                    conteudo,
                ) = desempacotar_publicacao(dados)
                if tipo == MSG_DELIVERY:
                    chave = (publisher_id, topico, message_id)
                    if qos == 2 and chave in publicacoes_recebidas:
                        print(
                            f"[Subscriber {process_id}] "
                            f"Duplicado G2 ignorado: "
                            f"Publisher={publisher_id}, Topico={topico}, "
                            f"Message ID={message_id}"
                        )
                    else:
                        print(
                            f"[Subscriber {process_id}] Publicação recebida:\n"
                            f"  Topico: {topico}\n"
                            f"  Conteudo: {conteudo[:60]}...\n"
                            f"  Payload: {len(conteudo.encode('utf-8'))} bytes\n"
                            f"  QoS: {qos}\n"
                            f"  Publisher ID: {publisher_id}\n"
                            f"  Message ID: {message_id}\n"
                            f"  Seq Num: {seq_num}"
                        )
                        registar_publicacao(
                            log_path,
                            process_id,
                            topico,
                            message_id,
                            publisher_id,
                        )
                        if qos == 2:
                            publicacoes_recebidas.add(chave)
                    ack = empacotar_ack(seq_num, message_id, publisher_id, topico)
                    udp_socket.sendto(ack, endereco)
                    print (f"[Subscriber {process_id}] ACK enviado para MessageID {message_id} (SeqNum {seq_num})")
            except socket.timeout:
                continue
            except (ValueError, UnicodeDecodeError) as e:
                print(f"[Subscriber {process_id}] Mesnsagem inválida: {e}")
        print(f"[Subscriber {process_id}] Tempo terminado")
            
    except Exception as e:
        print(f"[Erro Subscriber] Falha na comunicação com o Broker: {e}")
    finally:
        client_socket.close()
        udp_socket.close()