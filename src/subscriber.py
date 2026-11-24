import socket
import time

from protocols.subcontrol import (
    desempacotar_connack,
    empacotar_connect_sub,
    empacotar_subscribe,
    receber_mensagem,
    MSG_CONNACK,
)
from protocols.eventcast import desempacotar_publicacao, empacotar_ack, MSG_DELIVERY
from log import registar_publicacao

def iniciar(process_id, config):
    inicio = time.monotonic() #inicio do subscriber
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

        duration = int(config.get('duration', 45))
        print(f"[Subscriber {process_id}] À espera de publicações UDP...")
        udp_socket.settimeout(1.0)
        publicacoes_recebidas = set() #esta estrutura vai permitir guardar elementos e verificar se algum é repetido
        while True:
            tempo_restante = duration - (time.monotonic() - inicio)
            if tempo_restante <= 0:
                break
            udp_socket.settimeout(min(1.0, tempo_restante))
            try:
                dados, endereco = udp_socket.recvfrom(65535) #recebe datagrama UDP do broker
                tipo, qos, seq_num, message_id, topico, conteudo = (desempacotar_publicacao(dados))
                if tipo == MSG_DELIVERY:
                    chave = (topico, message_id)
                    if qos == 2 and chave in publicacoes_recebidas:
                        print(
                            f"[Subscriber {process_id}] "
                            f"Duplicado G2 ignorado: "
                            f"Topico={topico}, Message ID={message_id}"
                        )
                    else:
                        print(
                            f"[Subscriber {process_id}] Publicação recebida:\n"
                            f"  Topico: {topico}\n"
                            f"  Conteudo: {conteudo[:60]}...\n"
                            f"  Payload: {len(conteudo.encode('utf-8'))} bytes\n"
                            f"  QoS: {qos}\n"
                            f"  Message ID: {message_id}\n"
                            f"  Seq Num: {seq_num}"
                        )
                        registar_publicacao(log_path, process_id, topico, message_id)
                        if qos == 2:
                            publicacoes_recebidas.add(chave)
                    ack = empacotar_ack(seq_num, message_id, topico)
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