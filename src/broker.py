import ipaddress
import select
import socket
import threading
import time

from protocols.subcontrol import (
    desempacotar_connect_broker,
    desempacotar_connect_pub,
    desempacotar_connect_sub,
    desempacotar_connack,
    desempacotar_subscribe,
    desempacotar_unsubscribe,
    empacotar_connect_broker,
    empacotar_connack,
    receber_mensagem,
    MSG_CONNECT_BROKER,
    MSG_CONNECT_PUB,
    MSG_CONNECT_SUB,
    MSG_CONNACK,
    MSG_SUBSCRIBE,
    MSG_UNSUBSCRIBE,
)
from protocols.eventcast import (
    desempacotar_ack,
    desempacotar_publicacao,
    empacotar_ack,
    empacotar_publicacao,
    MSG_ACK,
    MSG_DELIVERY,
    MSG_PUBLISH,
)


def corresponde_topico(topico, filtro):
    if filtro.endswith("/*"):
        return topico.startswith(filtro[:-1])
    return topico == filtro


def _parse_peer(peer_config):
    try:
        peer_ip, peer_port = peer_config.rsplit(":", 1)
        ipaddress.IPv4Address(peer_ip)
        peer_port = int(peer_port)
    except (AttributeError, ValueError) as erro:
        raise ValueError(f"Peer inválido: {peer_config}") from erro
    if not 1 <= peer_port <= 65535:
        raise ValueError(f"Porta de peer inválida: {peer_port}")
    return peer_ip, peer_port


def _ip_local_para_peer(bind_ip, peer_ip, peer_port):
    if bind_ip != "0.0.0.0":
        return bind_ip
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect((peer_ip, peer_port))
        return probe.getsockname()[0]
    finally:
        probe.close()


def _deve_iniciar_sessao(bind_ip, control_port, peer_ip, peer_port):
    ip_local = _ip_local_para_peer(bind_ip, peer_ip, peer_port)
    local = (int(ipaddress.IPv4Address(ip_local)), control_port)
    remoto = (int(ipaddress.IPv4Address(peer_ip)), peer_port)
    return local < remoto


def _peer_por_endereco(peers, endereco):
    return next(
        (
            info for info in peers.values()
            if info["porta_udp"] is not None
            and (info["ip"], info["porta_udp"]) == endereco
        ),
        None,
    )


def _fechar_socket_peer(client_sock):
    try:
        client_sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    client_sock.close()


def retransmitir_pendentes(
    udp_socket,
    peers,
    pendentes,
    pendentes_lock,
    ack_timeout,
    max_retransmissions,
    stop_event,
):
    while not stop_event.is_set():
        agora = time.monotonic()
        retransmissoes = []
        peers_falhados = []
        with pendentes_lock:
            for subscriber_id, entregas in pendentes.items():
                for pending_key, entrega in entregas.items():
                    if (agora - entrega["ultimo_envio"] >= ack_timeout
                            and entrega["retransmissoes"] < max_retransmissions):
                        entrega["ultimo_envio"] = agora
                        entrega["retransmissoes"] += 1
                        retransmissoes.append(
                            (entrega["mensagem"], entrega["destino"],
                             f"subscriber {subscriber_id}", pending_key)
                        )

            for peer_id, peer in list(peers.items()):
                if not peer["connected"]:
                    continue
                expirou = any(
                    entrega["ultimo_envio"] > 0
                    and agora - entrega["ultimo_envio"] >= ack_timeout
                    and entrega["retransmissoes"] >= max_retransmissions
                    for entrega in peer["pendentes"].values()
                )
                if expirou:
                    if peers.get(peer_id) is peer and peer["connected"]:
                        client_sock = peer["client_sock"]
                        peer["connected"] = False
                        peer["client_sock"] = None
                        peers_falhados.append((peer_id, client_sock))
                    continue

                for pending_key, entrega in peer["pendentes"].items():
                    if entrega["ultimo_envio"] == 0:
                        entrega["ultimo_envio"] = agora
                        retransmissoes.append(
                            (entrega["mensagem"], entrega["destino"],
                             f"broker {peer_id}", pending_key)
                        )
                    elif (agora - entrega["ultimo_envio"] >= ack_timeout
                            and entrega["retransmissoes"] < max_retransmissions):
                        entrega["ultimo_envio"] = agora
                        entrega["retransmissoes"] += 1
                        retransmissoes.append(
                            (entrega["mensagem"], entrega["destino"],
                             f"broker {peer_id}", pending_key)
                        )

        for peer_id, client_sock in peers_falhados:
            print(
                f"[Broker] Broker {peer_id} não confirmou após "
                f"{max_retransmissions} retransmissões; sessão encerrada, "
                "pendências mantidas para a reconexão."
            )
            _fechar_socket_peer(client_sock)

        for mensagem, destino, recetor, pending_key in retransmissoes:
            try:
                udp_socket.sendto(mensagem, destino)
                print(
                    f"[Broker] Publicação {pending_key[2]} não está confirmada "
                    f"pelo {recetor} após {ack_timeout:.3f} segundos. "
                    "A retransmitir..."
                )
            except OSError as erro:
                if stop_event.is_set():
                    return
                print(f"[Broker] ERro na retransmissão: {erro}", flush=True)
        stop_event.wait(0.1)


def evict_subscribers(subscribers, pendentes, pendentes_lock, evict_after, stop_event):
    while not stop_event.is_set():
        agora = time.monotonic()
        sockets_para_fechar = []
        with pendentes_lock:
            for subscriber_id, entregas in list(pendentes.items()):
                if not entregas or subscriber_id not in subscribers:
                    continue

                info = subscribers[subscriber_id]
                instante_relevante = max(
                    info["ultima_confirmacao"],
                    info["inicio_pendente"],
                )
                if agora - instante_relevante > evict_after:
                    sockets_para_fechar.append((subscriber_id, info["client_sock"]))
                    del subscribers[subscriber_id]
                    del pendentes[subscriber_id]

        for subscriber_id, client_sock in sockets_para_fechar:
            print(f"[Broker] Subscriber {subscriber_id} expirou; sessão removida.")
            client_sock.close()
        stop_event.wait(0.1)


def _confirmar_ack(dados, endereco, subscribers, peers, pendentes, pendentes_lock):
    seq_num, message_id, publisher_id, topico = desempacotar_ack(dados)
    pending_key = (publisher_id, topico, message_id)
    with pendentes_lock:
        peer = _peer_por_endereco(peers, endereco)
        if peer is not None:
            entrega = peer["pendentes"].get(pending_key)
            if entrega is not None and entrega["seq_num"] == seq_num:
                del peer["pendentes"][pending_key]
                print(
                    f"[Broker] ACK confirmado do broker: "
                    f"message_id={message_id}, seq_num={seq_num}"
                )
                return

        for subscriber_id, info in subscribers.items():
            if (info["ip"], info["porta_udp"]) != endereco:
                continue
            entregas = pendentes.get(subscriber_id, {})
            entrega = entregas.get(pending_key)
            if entrega is not None and entrega["seq_num"] == seq_num:
                del entregas[pending_key]
                info["ultima_confirmacao"] = time.monotonic()
                if not entregas:
                    info["inicio_pendente"] = None
                print(
                    f"[Broker] ACK confirmado do subscriber {subscriber_id}: "
                    f"message_id={message_id}, seq_num={seq_num}"
                )
            else:
                print(
                    f"[Broker] ACK inválido do subscriber {subscriber_id}: "
                    f"message_id={message_id}, seq_num={seq_num}"
                )
            return


def _entregar_a_subscribers(
    udp_socket,
    topico,
    qos,
    message_id,
    publisher_id,
    conteudo,
    subscribers,
    pendentes,
    pendentes_lock,
):
    envios = []
    with pendentes_lock:
        for subscriber_id, info in subscribers.items():
            qos_filtros = [
                subscricao["qos"]
                for subscricao in info["subscricoes"]
                if corresponde_topico(topico, subscricao["topico"])
            ]
            if not qos_filtros:
                continue

            pending_key = (publisher_id, topico, message_id)
            entregas = pendentes.setdefault(subscriber_id, {})
            entrega = entregas.get(pending_key)
            if entrega is None:
                info["seq_num"] += 1
                seq_num = info["seq_num"]
                mensagem = empacotar_publicacao(
                    MSG_DELIVERY,
                    min(qos, max(qos_filtros)),
                    seq_num,
                    message_id,
                    publisher_id,
                    topico,
                    conteudo,
                )
                destino = (info["ip"], info["porta_udp"])
                entrega = {
                    "seq_num": seq_num,
                    "mensagem": mensagem,
                    "destino": destino,
                    "ultimo_envio": time.monotonic(),
                    "retransmissoes": 0,
                }
                entregas[pending_key] = entrega
                if len(entregas) == 1:
                    info["inicio_pendente"] = time.monotonic()
            else:
                entrega["ultimo_envio"] = time.monotonic()
                if info["inicio_pendente"] is None:
                    info["inicio_pendente"] = time.monotonic()
            envios.append((entrega["mensagem"], entrega["destino"], subscriber_id))

    for mensagem, destino, subscriber_id in envios:
        udp_socket.sendto(mensagem, destino)
        print(f"[Broker] Publicação {message_id} enviada para {subscriber_id}")


def _encaminhar_a_peers(
    udp_socket,
    topico,
    qos,
    message_id,
    publisher_id,
    conteudo,
    peer_origem,
    peers,
    pendentes_lock,
):
    envios = []
    with pendentes_lock:
        for peer_id, peer in peers.items():
            if peer is peer_origem:
                continue

            pending_key = (publisher_id, topico, message_id)
            entrega = peer["pendentes"].get(pending_key)
            if entrega is None:
                peer["seq_num"] += 1
                seq_num = peer["seq_num"]
                mensagem = empacotar_publicacao(
                    MSG_PUBLISH,
                    qos,
                    seq_num,
                    message_id,
                    publisher_id,
                    topico,
                    conteudo,
                )
                destino = (
                    (peer["ip"], peer["porta_udp"])
                    if peer["porta_udp"] is not None
                    else None
                )
                entrega = {
                    "seq_num": seq_num,
                    "mensagem": mensagem,
                    "destino": destino,
                    "ultimo_envio": time.monotonic(),
                    "retransmissoes": 0,
                }
                peer["pendentes"][pending_key] = entrega
            elif peer["connected"]:
                entrega["ultimo_envio"] = time.monotonic()
            if peer["connected"]:
                entrega["destino"] = (peer["ip"], peer["porta_udp"])
                envios.append((entrega["mensagem"], entrega["destino"], peer_id))

    for mensagem, destino, peer_id in envios:
        udp_socket.sendto(mensagem, destino)
        print(f"[Broker] Publicação {message_id} encaminhada ao broker {peer_id}")


def receber_publicacao(
    udp_socket,
    subscribers,
    peers,
    pendentes,
    pendentes_lock,
    stop_event,
):
    print("[Broker] À espera de publicações...")
    while not stop_event.is_set():
        try:
            dados, endereco = udp_socket.recvfrom(65535)
            if not dados:
                continue
            if dados[0] == MSG_ACK:
                _confirmar_ack(
                    dados, endereco, subscribers, peers, pendentes, pendentes_lock
                )
                continue

            (
                tipo,
                qos,
                seq_num,
                message_id,
                publisher_id,
                topico,
                conteudo,
            ) = (
                desempacotar_publicacao(dados)
            )
            if tipo != MSG_PUBLISH:
                raise ValueError(f"Tipo de publicação inválido: {tipo}")

            ack = empacotar_ack(seq_num, message_id, publisher_id, topico)
            udp_socket.sendto(ack, endereco)
            with pendentes_lock:
                peer_origem = _peer_por_endereco(peers, endereco)
            origem = "broker" if peer_origem is not None else "publisher"
            print(
                f"[Broker] Publicação recebida de {origem} {endereco}: "
                f"Topico={topico}, Conteudo={conteudo}, QoS={qos}, "
                f"Publisher={publisher_id}, MessageID={message_id}"
            )

            _entregar_a_subscribers(
                udp_socket,
                topico,
                qos,
                message_id,
                publisher_id,
                conteudo,
                subscribers,
                pendentes,
                pendentes_lock,
            )
            _encaminhar_a_peers(
                udp_socket,
                topico,
                qos,
                message_id,
                publisher_id,
                conteudo,
                peer_origem,
                peers,
                pendentes_lock,
            )
        except socket.timeout:
            continue
        except OSError as erro:
            if stop_event.is_set():
                break
            print(f"[Broker] Erro UDP: {erro}", flush=True)
            stop_event.wait(0.1)
            continue
        except ValueError as erro:
            print(f"[Broker] Publicação UDP inválida: {erro}")


def _registar_peer(peer_id, addr, porta_udp, client_sock, peers, pendentes_lock):
    with pendentes_lock:
        peer = peers.get(peer_id)
        if peer is not None and peer["connected"]:
            raise ValueError(f"Sessão duplicada com broker {peer_id}")
        if any(
            info is not peer
            and info["porta_udp"] is not None
            and (info["ip"], info["porta_udp"]) == (addr[0], porta_udp)
            for info in peers.values()
        ):
            raise ValueError(f"Sessão duplicada com broker {peer_id}")
        if peer is not None:
            peer["ip"] = addr[0]
            peer["porta_udp"] = porta_udp
            peer["client_sock"] = client_sock
            peer["connected"] = True
            for entrega in peer["pendentes"].values():
                entrega["destino"] = (addr[0], porta_udp)
                entrega["ultimo_envio"] = 0
                entrega["retransmissoes"] = 0
            return peer
        peers[peer_id] = {
            "ip": addr[0],
            "porta_udp": porta_udp,
            "client_sock": client_sock,
            "connected": True,
            "seq_num": 0,
            "pendentes": {},
        }
        return peers[peer_id]


def atender_cliente(
    client_sock,
    addr,
    data_port,
    peer_ips,
    subscribers,
    peers,
    pendentes,
    pendentes_lock,
):
    print(f"[Broker] Novo cliente ligado: {addr}")
    tipo_msg = None
    process_id_cliente = None
    peer_info = None

    try:
        tipo_msg, payload_connect = receber_mensagem(client_sock)
        if tipo_msg == MSG_CONNECT_SUB:
            process_id_cliente, porta_udp_sub = desempacotar_connect_sub(payload_connect)
            agora = time.monotonic()
            with pendentes_lock:
                subscribers[process_id_cliente] = {
                    "ip": addr[0],
                    "porta_udp": porta_udp_sub,
                    "subscricoes": [],
                    "client_sock": client_sock,
                    "ultima_confirmacao": agora,
                    "inicio_pendente": None,
                    "seq_num": 0,
                }
            print(
                f"[Broker] Subscriber {process_id_cliente} registado: "
                f"{addr[0]}:{porta_udp_sub}"
            )
        elif tipo_msg == MSG_CONNECT_PUB:
            process_id_cliente = desempacotar_connect_pub(payload_connect)
            print(f"[Broker] Publisher {process_id_cliente} registado.")
        elif tipo_msg == MSG_CONNECT_BROKER:
            process_id_cliente, porta_udp_peer = desempacotar_connect_broker(
                payload_connect
            )
            if addr[0] not in peer_ips:
                raise ValueError(f"Broker não configurado tentou ligar-se: {addr[0]}")
            peer_info = _registar_peer(
                process_id_cliente,
                addr,
                porta_udp_peer,
                client_sock,
                peers,
                pendentes_lock,
            )
            print(
                f"[Broker] Sessão com broker {process_id_cliente}: "
                f"{addr[0]}:{porta_udp_peer}"
            )
        else:
            raise ValueError(f"Tipo de ligação desconhecida: {tipo_msg}")

        client_sock.sendall(empacotar_connack(int(data_port)))

        while True:
            tipo, payload = receber_mensagem(client_sock)
            if tipo == MSG_SUBSCRIBE and tipo_msg == MSG_CONNECT_SUB:
                topico, qos = desempacotar_subscribe(payload)
                with pendentes_lock:
                    subscricoes = subscribers[process_id_cliente]["subscricoes"]
                    existente = next(
                        (sub for sub in subscricoes if sub["topico"] == topico),
                        None,
                    )
                    if existente is None:
                        subscricoes.append({"topico": topico, "qos": qos})
                    else:
                        existente["qos"] = qos
                print(
                    f"[Broker] Subscrição guardada: "
                    f"{process_id_cliente} -> {topico} (QoS {qos})"
                )
            elif tipo == MSG_UNSUBSCRIBE and tipo_msg == MSG_CONNECT_SUB:
                topico = desempacotar_unsubscribe(payload)
                with pendentes_lock:
                    subscricoes = subscribers[process_id_cliente]["subscricoes"]
                    subscricoes_ativas = [
                        sub for sub in subscricoes if sub["topico"] != topico
                    ]
                    subscribers[process_id_cliente]["subscricoes"] = subscricoes_ativas
                    entregas = pendentes.get(process_id_cliente, {})
                    for pending_key in list(entregas):
                        if not any(
                            corresponde_topico(pending_key[1], sub["topico"])
                            for sub in subscricoes_ativas
                        ):
                            del entregas[pending_key]
                    if not entregas:
                        subscribers[process_id_cliente]["inicio_pendente"] = None
                print(
                    f"[Broker] Subscrição cancelada: "
                    f"{process_id_cliente} -> {topico}"
                )
            else:
                raise ValueError(f"Mensagem inesperada na sessão: {tipo}")

    except ConnectionError:
        print(f"[Broker] Cliente {addr} terminou a ligação.")
    except OSError as erro:
        print(f"[Erro Broker - {addr}] {erro}")
    except ValueError as erro:
        print(f"[Erro Broker - {addr}] {erro}")
    finally:
        if tipo_msg == MSG_CONNECT_SUB and process_id_cliente is not None:
            with pendentes_lock:
                subscriber = subscribers.get(process_id_cliente)
                if subscriber is not None and subscriber["client_sock"] is client_sock:
                    del subscribers[process_id_cliente]
                    pendentes.pop(process_id_cliente, None)
                    print(
                        f"[Broker] Subscriber {process_id_cliente} "
                        "removido da lista de subscritores."
                    )
        if peer_info is not None:
            with pendentes_lock:
                if (peers.get(process_id_cliente) is peer_info and peer_info["client_sock"] is client_sock):
                    peer_info["connected"] = False
                    peer_info["client_sock"] = None
        client_sock.close()
        print(f"[Broker] Sessão TCP com {addr} terminada.")


def _ligar_peer(
    process_id,
    peer_ip,
    peer_port,
    data_port,
    peers,
    pendentes_lock,
    stop_event,
):
    peer_id = f"{peer_ip}:{peer_port}"
    with pendentes_lock:
        peer_info = peers.get(peer_id)
        if peer_info is None:
            peer_info = {
                "ip": peer_ip,
                "porta_udp": None,
                "client_sock": None,
                "connected": False,
                "seq_num": 0,
                "pendentes": {},
            }
            peers[peer_id] = peer_info

    while not stop_event.is_set():
        client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_sock.settimeout(1.0)
        try:
            client_sock.connect((peer_ip, peer_port))
            client_sock.sendall(
                empacotar_connect_broker(process_id, int(data_port))
            )
            tipo, payload = receber_mensagem(client_sock)
            if tipo != MSG_CONNACK:
                raise ValueError(f"Resposta inesperada do broker: tipo {tipo}")
            peer_data_port = desempacotar_connack(payload)
            with pendentes_lock:
                duplicado = any(
                    info is not peer_info
                    and info["porta_udp"] is not None
                    and (info["ip"], info["porta_udp"])
                    == (peer_ip, peer_data_port)
                    for info in peers.values()
                )
                if duplicado:
                    raise ValueError(f"Sessão duplicada com broker {peer_id}")
                peer_info["ip"] = peer_ip
                peer_info["porta_udp"] = peer_data_port
                peer_info["client_sock"] = client_sock
                peer_info["connected"] = True
                for entrega in peer_info["pendentes"].values():
                    entrega["destino"] = (peer_ip, peer_data_port)
                    entrega["ultimo_envio"] = 0
                    entrega["retransmissoes"] = 0
            print(
                f"[Broker {process_id}] Sessão com broker {peer_id}: "
                f"{peer_ip}:{peer_data_port}"
            )
            while not stop_event.is_set():
                legivel, _, excecional = select.select(
                    [client_sock], [], [client_sock], 0.2
                )
                if excecional:
                    raise ConnectionError(f"Falha na sessão com broker {peer_id}")
                if legivel:
                    if not client_sock.recv(1):
                        raise ConnectionError(
                            f"Broker {peer_id} terminou a sessão TCP"
                        )
                    raise ValueError(
                        f"Mensagem SubControl inesperada do broker {peer_id}"
                    )
        except (ConnectionError, OSError, ValueError) as erro:
            if not stop_event.is_set():
                print(
                    f"[Broker {process_id}] Ligação a {peer_id} falhou: {erro}; "
                    "nova tentativa em 0.5 s."
                )
        finally:
            with pendentes_lock:
                if (
                    peers.get(peer_id) is peer_info
                    and peer_info["client_sock"] is client_sock
                ):
                    peer_info["connected"] = False
                    peer_info["client_sock"] = None
            _fechar_socket_peer(client_sock)

        if not stop_event.is_set():
            stop_event.wait(0.5)


def iniciar(process_id, config):
    inicio = time.monotonic()
    bind_ip = config['bind']
    control_port = int(config['control_port'])
    data_port = int(config['data_port'])
    duration = float(config['duration'])
    evict_after = float(config['evict_after'])
    ack_timeout = float(config.get('ack_timeout', 0.250))
    max_retransmissions = int(config.get('max_retransmissions', 3))
    if not 1 <= control_port <= 65535:
        raise ValueError("Porta TCP inválida")
    if not 0 <= data_port <= 65535:
        raise ValueError("Porta UDP inválida")
    if ack_timeout <= 0:
        raise ValueError("Timeout de ACK inválido")
    if max_retransmissions < 0:
        raise ValueError("Número máximo de retransmissões inválido")

    peers_config = [_parse_peer(peer) for peer in config.get('peer', [])]
    peer_ips = {peer_ip for peer_ip, _ in peers_config}
    subscribers = {}
    peers = {}
    pendentes = {}
    pendentes_lock = threading.Lock()
    stop_event = threading.Event()

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.bind((bind_ip, data_port))
    porta_udp_local = udp_socket.getsockname()[1]
    print(
        f"[Broker {process_id}] EventCast a escutar em "
        f"{bind_ip}:{porta_udp_local} (UDP)"
    )

    try:
        server_socket.bind((bind_ip, control_port))
        server_socket.listen(10)
        server_socket.settimeout(0.2)
        print(
            f"[Broker {process_id}] SubControl a escutar em "
            f"{bind_ip}:{control_port} (TCP)..."
        )
    except OSError:
        server_socket.close()
        udp_socket.close()
        raise

    threads = [
        threading.Thread(
            target=receber_publicacao,
            args=(
                udp_socket,
                subscribers,
                peers,
                pendentes,
                pendentes_lock,
                stop_event,
            ),
            daemon=True,
        ),
        threading.Thread(
            target=retransmitir_pendentes,
            args=(
                udp_socket,
                peers,
                pendentes,
                pendentes_lock,
                ack_timeout,
                max_retransmissions,
                stop_event,
            ),
            daemon=True,
        ),
        threading.Thread(
            target=evict_subscribers,
            args=(subscribers, pendentes, pendentes_lock, evict_after, stop_event),
            daemon=True,
        ),
    ]
    for thread in threads:
        thread.start()

    for peer_ip, peer_port in peers_config:
        if _deve_iniciar_sessao(bind_ip, control_port, peer_ip, peer_port):
            thread = threading.Thread(
                target=_ligar_peer,
                args=(
                    process_id,
                    peer_ip,
                    peer_port,
                    porta_udp_local,
                    peers,
                    pendentes_lock,
                    stop_event,
                ),
                daemon=True,
            )
            thread.start()
            threads.append(thread)

    try:
        print("[Broker] À espera de clientes...")
        while time.monotonic() - inicio < duration:
            try:
                cliente_sock, addr = server_socket.accept()
            except socket.timeout:
                continue
            thread_cliente = threading.Thread(
                target=atender_cliente,
                args=(
                    cliente_sock,
                    addr,
                    porta_udp_local,
                    peer_ips,
                    subscribers,
                    peers,
                    pendentes,
                    pendentes_lock,
                ),
                daemon=True,
            )
            thread_cliente.start()
    except KeyboardInterrupt:
        print("\n[Broker] A encerrar")
    finally:
        stop_event.set()
        with pendentes_lock:
            sockets_sessoes = [
                info["client_sock"]
                for info in list(subscribers.values()) + list(peers.values())
                if info["client_sock"] is not None
            ]
        for sessao in sockets_sessoes:
            sessao.close()
        server_socket.close()
        udp_socket.close()
