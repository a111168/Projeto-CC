import struct

MSG_PUBLISH = 1 
MSG_DELIVERY = 2
MSG_ACK = 3

HEADER_FORMAT = "!BBIQHHH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

ACK_HEADER_FORMAT = "!BIQHH"
ACK_HEADER_SIZE = struct.calcsize(ACK_HEADER_FORMAT)


def empacotar_publicacao(
    tipo, qos, seq_num, message_id, publisher_id, topico, conteudo
):
    publisher_id_bytes = publisher_id.encode("utf-8")
    topico_bytes = topico.encode("utf-8")
    conteudo_bytes = conteudo.encode("utf-8")
    if len(publisher_id_bytes) > 0xffff:
        raise ValueError("Identificador de Publisher demasiado grande")
    cabecalho = struct.pack(
        HEADER_FORMAT,
        tipo,
        qos,
        seq_num,
        message_id,
        len(publisher_id_bytes),
        len(topico_bytes),
        len(conteudo_bytes)
    )
    return cabecalho + publisher_id_bytes + topico_bytes + conteudo_bytes

def desempacotar_publicacao(dados):
    if len(dados) < HEADER_SIZE:
        raise ValueError("Cabeçalho EventCast incompleto")
    cabecalho = dados[:HEADER_SIZE] 
    (
        tipo,
        qos,
        seq_num,
        message_id,
        len_publisher_id,
        len_topico,
        len_conteudo,
    ) = struct.unpack(HEADER_FORMAT, cabecalho)

    tamanho_esperado = HEADER_SIZE + len_publisher_id + len_topico + len_conteudo
    if len(dados) != tamanho_esperado:
        raise ValueError("Tamanho da mensagem EventCast inválida")
    inicio_publisher_id = HEADER_SIZE
    fim_publisher_id = inicio_publisher_id + len_publisher_id
    publisher_id = dados[inicio_publisher_id:fim_publisher_id].decode("utf-8")
    inicio_topico = fim_publisher_id
    fim_topico = inicio_topico + len_topico
    topico = dados[inicio_topico:fim_topico].decode("utf-8")

    conteudo = dados[fim_topico:].decode("utf-8")
    return tipo, qos, seq_num, message_id, publisher_id, topico, conteudo


def empacotar_ack(seq_num, message_id, publisher_id, topico):
    publisher_id_bytes = publisher_id.encode("utf-8")
    topico_bytes = topico.encode("utf-8")
    if len(publisher_id_bytes) > 0xffff:
        raise ValueError("Identificador de Publisher demasiado grande")
    if len(topico_bytes) > 0xffff:
        raise ValueError("Tópico demasiado grande")
    return struct.pack(
        ACK_HEADER_FORMAT,
        MSG_ACK,
        seq_num,
        message_id,
        len(publisher_id_bytes),
        len(topico_bytes),
    ) + publisher_id_bytes + topico_bytes

def desempacotar_ack(dados):
    if len(dados) < ACK_HEADER_SIZE:
        raise ValueError("Tamanho da mensagem ACK inválido")

    tipo, seq_num, message_id, publisher_id_length, topic_length = struct.unpack(
        ACK_HEADER_FORMAT,
        dados[:ACK_HEADER_SIZE]
    )

    if tipo != MSG_ACK:
        raise ValueError(f"Tipo de mensagem ACK inválido: {tipo}")

    if len(dados) != ACK_HEADER_SIZE + publisher_id_length + topic_length:
        raise ValueError("Tamanho da mensagem ACK inválido")

    inicio_topico = ACK_HEADER_SIZE + publisher_id_length
    publisher_id = dados[ACK_HEADER_SIZE:inicio_topico].decode("utf-8")
    topico = dados[inicio_topico:].decode("utf-8")
    return seq_num, message_id, publisher_id, topico