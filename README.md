# Projeto-CC
Um projeto para desenvolver o trabalho prático II de CC.

Alunos:
a111168-Luís Gonçalves
a111332-Ivo Gomes
a111169-Daniela Martins

# Como executar:
1. Abrir 3 terminais
2. Terminal 1: ./run.sh broker --id b1 --config configs/broker1.conf
3. Terminal 2: ./run.sh subscriber --id s1 --config configs/sub1.conf
4. Terminal 3: ./run.sh publisher --id p1 --config configs/pub1.conf

# Testar perdas manualmente no CORE

## Preparação

Iniciar a topologia do CORE e abrir terminais nos nós:

- `broker1`: executa o broker;
- `sub1`: executa o subscriber;
- `pub1`: executa o publisher.

Usar as configurações do projeto:

```text
configs/broker1.conf
configs/sub1.conf
configs/pub1.conf
```

## Iniciar o broker

No terminal do nó `broker1`:

```bash
cd /media/sf_Projeto-CC
./run.sh broker --id b1 --config configs/broker1.conf
```

O broker deve mostrar que está a escutar em:

```text
10.0.3.20:7310
```

## Iniciar o subscriber

No terminal do nó `sub1`:

```bash
cd /media/sf_Projeto-CC
./run.sh subscriber --id s1 --config configs/sub1.conf
```

## Iniciar o publisher

No terminal do nó `pub1`:

```bash
cd /media/sf_Projeto-CC
./run.sh publisher --id p1 --config configs/pub1.conf
```

A configuração pode usar, por exemplo:

```ini
start_after = 2
drain = 10
ack_timeout = 0.250
max_retransmissions = 3
payload_size = 250
publish = north/station7/temperature qos=1 count=200 rate=10
```

Esta carga gera 200 publicações com cerca de 250 bytes de payload. O timeout
de ACK é 250 ms e cada salto tenta retransmitir no máximo três vezes.

## Capturar com Wireshark

No `broker1`, abrir o Wireshark na interface `eth0` e iniciar a captura antes dos processos.

Filtro de visualização:

```text
udp.port == 7311
```

Antes de aplicar perdas, guardar uma primeira captura sem perdas, por exemplo:

```text
sem-perdas.pcapng
```

Com 200 publicações e um subscriber, são esperados 800 datagramas UDP sem
perdas:

```text
200 publicações publisher -> broker
200 ACKs broker -> publisher
200 entregas broker -> subscriber
200 ACKs subscriber -> broker
```


### Perda publisher -> broker

No nó `pub1`:

```bash
sudo tc qdisc replace dev eth0 root netem loss 20%
```

Confirmar:

```bash
sudo tc qdisc show dev eth0
```

### Perda broker -> subscriber

No nó `broker1`:

```bash
sudo tc qdisc replace dev eth0 root netem loss 20%
```

Neste caso, o broker pode retransmitir `MSG_DELIVERY` ao subscriber.

### Perda dos ACKs do subscriber

No nó `sub1`:

```bash
sudo tc qdisc replace dev eth0 root netem loss 20%
```

Neste caso, o subscriber recebe e regista a entrega, mas o ACK pode perder-se. Como o sistema usa G1, a retransmissão pode ficar registada novamente no log do subscriber.

Para aplicar a mesma perda em vários sentidos, executar `netem` separadamente no nó correspondente.

Começar com 10% ou 20%. Repetir com 30% apenas depois de confirmar o funcionamento inicial.

## Teste com delay
sudo tc qdisc replace dev eth0 root netem delay 100ms

## Teste com jitter
sudo tc qdisc replace dev eth0 root netem delay 100ms 30ms

## Teste com duplicados
sudo tc qdisc replace dev eth0 root netem duplicate 20%

## Teste com todos
sudo tc qdisc replace dev eth0 root netem delay 100ms 30ms loss 20% duplicate 20%

## Observar retransmissões

No publisher:

```text
Publicação não confirmada pelo broker
A retransmitir
```

No broker:

```text
Publicação não está confirmada pelo subscriber
A retransmitir
```

No Wireshark:

```text
udp.port == 7311
```

Repetições do mesmo par:

```text
<topico> <message_id>
```

indicam retransmissões.

Os identificadores têm âmbitos diferentes:

- `message_id` identifica a publicação de ponta a ponta e mantém o mesmo valor
  do publisher ao broker e ao subscriber;
- `seq_num` identifica a transmissão entre dois nós. O publisher usa a sua
  própria sequência na direção publisher -> broker; o broker usa outra
  sequência na direção broker -> subscriber.

Um ACK devolve o `message_id` da publicação e o `seq_num` do salto em que a
transmissão foi feita.

## Testes da Fase 3

Os testes seguintes verificam G2, fan-out independente, seletividade e filtros
sobrepostos. São os requisitos da Fase 3 (enunciado, §6, p. 9); a semântica de
G1/G2 está em §4, pp. 4–5, e as regras de filtros sobrepostos em §3.4, p. 3.

Executar cada cenário separadamente. Em cada terminal CORE, começar na raiz
do projeto, isto é, a diretoria que contém `run.sh` e `configs/`. Confirmar
antes de executar os comandos:

```bash
pwd
ls run.sh configs
```

Se `run.sh` não aparecer, mudar para a raiz do projeto com
`cd /path/to/Projeto-CC`, substituindo o caminho pelo caminho real do projeto.
Os comandos abaixo assumem que já estás nessa diretoria.

Antes de começar:

1. Terminar processos de testes anteriores.
2. Remover `netem` nos nós em que tenha sido aplicado:

   ```bash
   sudo tc qdisc del dev eth0 root
   ```

   Se o comando disser que não existe uma disciplina `qdisc`, não havia perda
   configurada nesse nó.
3. Limpar os logs relevantes, sem remover a diretoria:

   ```bash
   : > /tmp/tp2/pub1.log
   : > /tmp/tp2/sub1.log
   : > /tmp/tp2/sub2.log
   : > /tmp/tp2/sub3.log
   ```

4. Iniciar o broker antes dos subscribers e o publisher por último. Manter
   `start_after` para dar tempo aos subscribers de completar as subscrições
   antes da primeira publicação.

### 1. G2 com perda de ACK

Este teste verifica que o subscriber não escreve duas vezes a mesma publicação
QoS 2, mesmo que o ACK se perca. O subscriber deve voltar a enviar ACK quando
recebe uma retransmissão duplicada. (Enunciado, §4, pp. 4–5.)

Configuração (substituir a linha existente de subscrição, não acrescentar uma
segunda subscrição):

- `pub1.conf`: manter o fluxo em `qos=2`;
- `sub2.conf`: manter a subscrição em `qos=2`;
- executar apenas `sub2` neste cenário, para o resultado não ser confundido
  com uma subscrição QoS 1.

No terminal do `broker1`, iniciar o broker para acompanhar as retransmissões:

```bash
./run.sh broker --id b1 --config configs/broker1.conf
```

No terminal do `sub2`, iniciar o subscriber em primeiro plano:

```bash
./run.sh subscriber --id s2 --config configs/sub2.conf
```

Esperar que o terminal mostre que o subscriber estabeleceu a sessão e enviou a
subscrição. Mantendo esse processo em execução, abrir um segundo terminal para
o mesmo nó `sub2` e aplicar a perda:

```bash
cd /path/to/Projeto-CC
sudo tc qdisc replace dev eth0 root netem loss 10%
```

No terminal do `pub1`, iniciar o publisher:

```bash
./run.sh publisher --id p1 --config configs/pub1.conf
```

Quando o publisher terminar, voltar ao terminal onde o subscriber está a
correr e carregar `Ctrl+C`. Depois, no segundo terminal de `sub2`, remover
`netem`:

```bash
sudo tc qdisc del dev eth0 root
```

O `netem` em `sub2` afeta os ACKs UDP que saem desse nó. Espera-se observar
retransmissões no broker e mensagens `Duplicado G2 ignorado` no subscriber.
Cada duplicado deve receber ACK, apesar de não ser escrito novamente no log.
As mensagens de diagnóstico aparecem nos terminais do broker e do subscriber.

Confirmar os registos:

```bash
wc -l /tmp/tp2/pub1.log /tmp/tp2/sub2.log
awk '{print $4}' /tmp/tp2/sub2.log | sort -n | uniq -d
awk '{print $4}' /tmp/tp2/sub2.log | sort -n | uniq | wc -l
```

Com a configuração atual de 200 publicações, espera-se 200 linhas no log do
publisher, 200 no do `sub2`, 200 IDs únicos e nenhuma saída no comando de IDs
duplicados. Se o publisher reportar publicações sem ACK ao terminar `drain`,
o teste não passou: guarda os logs e a captura para investigar antes de
repeti-lo.

### 2. Fan-out independente

Este teste verifica que a falta de ACK de um subscriber não impede a entrega
ao outro. O estado pendente tem de ser independente por subscriber (enunciado,
§2, p. 1, e §6, p. 9).

Iniciar o broker e os subscribers em primeiro plano, cada um no seu terminal.
Esperar que ambos estabeleçam a sessão e enviem as subscrições. No segundo
terminal do nó `sub1`, aplicar perda total aos datagramas de saída:

```bash
cd /path/to/Projeto-CC
sudo tc qdisc replace dev eth0 root netem loss 100%
```

Executar o publisher em `pub1`:

```bash
./run.sh publisher --id p1 --config configs/pub1.conf
```

Como o `netem` foi aplicado depois da subscrição, o `sub1` continua a receber
publicações, mas os seus ACKs UDP de saída perdem-se. O `sub2`, sem perda,
deve continuar a confirmar as suas entregas. Com `evict_after = 5`, o broker
deve expirar o `sub1` sem deixar de confirmar as entregas ao `sub2`.
Espera-se que o `sub2` registe as 200 publicações e que o broker indique a
expiração do `sub1`.

Depois de recolher os logs, carregar `Ctrl+C` nos terminais dos subscribers.
No segundo terminal de `sub1`, remover a perda:

```bash
sudo tc qdisc del dev eth0 root
```

Verificar o log do `sub2`:

```bash
wc -l /tmp/tp2/sub2.log
awk '{print $4}' /tmp/tp2/sub2.log | sort -n | uniq | wc -l
```


### 3. Seletividade dos filtros

Este teste verifica que cada subscriber recebe apenas os tópicos pedidos
(enunciado, §3.4, p. 3, e §6, p. 9).

Preparar temporariamente três configurações. Substituir todas as linhas
`publish`/`subscribe` anteriores dos respetivos ficheiros; não deixar os fluxos
ou filtros antigos ativos:

- `pub1.conf`: dois fluxos, ambos com 20 publicações:

  ```ini
  publish = north/station7/temperature qos=2 count=20 rate=10
  publish = north/station7/humidity qos=2 count=20 rate=10
  ```

- `sub1.conf`:

  ```ini
  subscribe = north/station7/temperature qos=2
  ```

- `sub2.conf`:

  ```ini
  subscribe = north/station7/humidity qos=2
  ```

`sub3.conf` já subscreve `south/*`; pode ser usado como controlo negativo:
nenhum dos dois fluxos `north/...` deve chegar-lhe.

Limpar os logs e iniciar o broker, os três subscribers e, por último, o
publisher. No fim, interromper os subscribers com `Ctrl+C` e verificar:

```bash
grep -c ' north/station7/temperature ' /tmp/tp2/sub1.log
grep -c ' north/station7/humidity ' /tmp/tp2/sub1.log
grep -c ' north/station7/temperature ' /tmp/tp2/sub2.log
grep -c ' north/station7/humidity ' /tmp/tp2/sub2.log
wc -l /tmp/tp2/sub3.log
```

Esperado: 20 temperaturas em `sub1`, zero humidades em `sub1`, zero
temperaturas em `sub2`, 20 humidades em `sub2` e zero entregas em `sub3`.
Os filtros são aplicados no arranque; não é necessário testar subscrições
dinâmicas nesta fase.

### 4. Filtros sobrepostos e QoS efetivo

Este teste verifica que vários filtros do mesmo subscriber não causam várias
cópias, e que a entrega usa o QoS mais forte entre os filtros correspondentes,
sem exceder o QoS publicado (enunciado, §3.4, p. 3, e §4, p. 5).

Preparar temporariamente. Substituir as linhas `publish` e `subscribe`
anteriores; não as acrescentar às configurações do teste precedente:

- `pub1.conf`: um fluxo com 20 publicações:

  ```ini
  publish = north/station7/temperature qos=2 count=20 rate=10
  ```

- `sub1.conf`: estes três filtros sobrepostos:

  ```ini
  subscribe = north/station7/temperature qos=1
  subscribe = north/station7/* qos=2
  subscribe = north/* qos=1
  ```

Executar apenas `sub1` como subscriber, sem perdas, e iniciar o publisher
depois de o subscriber confirmar que enviou as subscrições. No terminal do
subscriber, as entregas devem indicar `QoS: 2`.

Na captura do Wireshark no `broker1`, filtrar as entregas broker → `sub1`:

```text
ip.src == 10.0.3.20 && ip.dst == 10.0.2.31 && udp.srcport == 7311
```

Esperado: 20 datagramas de entrega, uma cópia por publicação. No log:

```bash
wc -l /tmp/tp2/sub1.log
awk '{print $4}' /tmp/tp2/sub1.log | sort -n | uniq -d
```

Esperado: 20 linhas e nenhuma saída de IDs duplicados. Este ensaio é sem
perdas: duplicados causados por retransmissão em G1 são um comportamento
diferente dos duplicados causados por filtros sobrepostos.

Para verificar também que o QoS da publicação limita o QoS da subscrição,
repetir o ensaio com o fluxo do publisher em `qos=1`, mantendo os filtros
sobrepostos. As entregas devem agora indicar `QoS: 1`, mesmo que um dos filtros
tenha `qos=2` (enunciado, §4, p. 5).

No fim de cada teste, repor as configurações originais. Estes cenários usam
subscrições iniciais, conforme a chave `subscribe`; subscrições e cancelamentos
durante a execução (`at`) pertencem à Fase 4.

## Testar expulsão de subscriber

Este teste verifica que o broker expira um subscriber que não confirma as
entregas. A perda é aplicada apenas depois da subscrição; o processo
permanece ativo e deve ser terminado com `Ctrl+C` depois de recolher os
resultados. Confirmar também que o `sub1` tem uma duração suficientemente
longa:

```ini
duration = 300
```

Iniciar primeiro o broker no terminal do `broker1`:

```bash
./run.sh broker --id b1 --config configs/broker1.conf
```

No terminal do `sub1`, iniciar o subscriber em primeiro plano:

```bash
./run.sh subscriber --id s1 --config configs/sub1.conf
```

Esperar que o terminal confirme a subscrição. Num segundo terminal do mesmo nó
`sub1`, aplicar perda total aos datagramas de saída:

```bash
cd /path/to/Projeto-CC
sudo tc qdisc replace dev eth0 root netem loss 100%
```

No terminal do `pub1`, iniciar o publisher:

```bash
./run.sh publisher --id p1 --config configs/pub1.conf
```

Confirmar que o broker tem o valor `evict_after` configurado:

```ini
evict_after = 5
```

Resultado esperado:

- o broker regista que as publicações não foram confirmadas;
- o broker retransmite as entregas pendentes;
- após 5 segundos, regista:

```text
Subscriber s1 expirou; sessão removida.
```

- a sessão do subscriber é removida.

O publisher deve continuar a receber os ACKs das publicações do broker. O log
do subscriber pode conter várias linhas repetidas da mesma publicação, pois as
retransmissões são permitidas pela política G1.

Consultar as mensagens do broker no terminal onde está a correr e as
publicações recebidas no log do subscriber:

```bash
tail -n 30 /tmp/tp2/sub1.log
```

Depois de recolher a evidência, carregar `Ctrl+C` no terminal onde `sub1`
está a correr e remover `netem` no segundo terminal do mesmo nó:

```bash
sudo tc qdisc del dev eth0 root
```

## Remover perdas

Executar em todos os nós onde foi aplicado `netem`:

```bash
sudo tc qdisc del dev eth0 root
```

Confirmar:

```bash
sudo tc qdisc show dev eth0
```

Não deve existir saída com `netem`.

## Recolher resultados

Logs:

```bash
wc -l /tmp/tp2/pub1.log
wc -l /tmp/tp2/sub1.log
tail -n 30 /tmp/tp2/sub1.log
```

Guardar no Wireshark:

```text
com-perdas.pcapng
```

Relatório do teste:

- percentagem de perda;
- nó e sentido em que a perda foi aplicada;
- número de publicações publicadas;
- número de entregas registadas;
- número de linhas repetidas no log G1;
- número de retransmissões;
- tempo até à expulsão, caso exista;
- número total de pacotes UDP mostrados no Wireshark.

## Testes da Fase 4: vários brokers

Os cenários abaixo verificam a cadeia `broker1 — broker2 — broker3`, as ações
`at` e a recuperação de entregas pendentes entre brokers. Correspondem aos
requisitos do enunciado, §3.5, pp. 3–4, e §6, p. 9. Executar cada cenário
separadamente na topologia CORE da Fase 4.

Em cada terminal CORE, entrar na diretoria partilhada do projeto:

```bash
cd /media/sf_Projeto-CC
```

Confirmar que existem as configurações:

```bash
ls configs/broker1-phase4.conf configs/broker2.conf configs/broker3.conf \
   configs/pub1.conf configs/sub3-broker3.conf
```

Os logs são escritos dentro dos nós CORE em `/tmp/tp2`; criar a diretoria
antes de iniciar os processos, se ainda não existir:

```bash
mkdir -p /tmp/tp2
```

### Percurso broker1 → broker2 → broker3

1. Limpar os logs no nó `pub1` e no nó `broker3`:

   ```bash
   : > /tmp/tp2/pub1.log
   : > /tmp/tp2/sub3.log
   ```

2. Iniciar um broker por terminal, nesta ordem:

   ```bash
   # broker3
   ./run.sh broker --id b3 --config configs/broker3.conf
   ```

   ```bash
   # broker2
   ./run.sh broker --id b2 --config configs/broker2.conf
   ```

   ```bash
   # broker1
   ./run.sh broker --id b1 --config configs/broker1-phase4.conf
   ```

   Confirmar nos terminais que `broker2` estabeleceu sessão com os dois
   vizinhos e que `broker1` e `broker3` estabeleceram sessão com `broker2`.
   A ligação é apenas entre vizinhos imediatos; `broker1` não se liga
   diretamente a `broker3`.

3. No nó `sub3`, iniciar o subscriber ligado ao `broker3`:

   ```bash
   ./run.sh subscriber --id s3 --config configs/sub3-broker3.conf
   ```

   No nó `pub1`, iniciar o publisher ligado ao `broker1`:

   ```bash
   ./run.sh publisher --id p1 --config configs/pub1.conf
   ```

   O filtro `north/*` de `s3` deve corresponder às publicações `north/...` de
   `pub1`. Espera-se que os 200 `message_id` publicados cheguem ao log de
   `s3`, apesar de estarem ligados a brokers diferentes:

   ```bash
   wc -l /tmp/tp2/pub1.log /tmp/tp2/sub3.log
   diff -u <(awk '{print $4}' /tmp/tp2/pub1.log | sort -n) \
           <(awk '{print $4}' /tmp/tp2/sub3.log | sort -n)
   awk 'NF != 4 { print "Número de campos inválido na linha", NR; erro=1 }
        END { exit erro }' /tmp/tp2/pub1.log /tmp/tp2/sub3.log
   ```

   Espera-se 200 linhas em cada ficheiro, nenhuma diferença de IDs e quatro
   campos por linha. A captura Wireshark deve mostrar EventCast nas ligações
   `broker1—broker2` e `broker2—broker3`.

### Subscrição remota feita depois do arranque

Este cenário verifica que uma subscrição criada durante a execução passa a
receber publicações, como exige o enunciado (§3.5, p. 4). Executar primeiro
os brokers e confirmar as sessões, como no cenário anterior.

Temporariamente, em `configs/sub3-broker3.conf`, remover as linhas
`subscribe` iniciais e usar:

```ini
at = 2 subscribe=north/* qos=2
```

Limpar `/tmp/tp2/pub1.log` e `/tmp/tp2/sub3.log`. Iniciar o publisher em
`pub1`; cerca de cinco segundos depois, iniciar `s3` em `broker3` com a
configuração temporária:

```bash
./run.sh publisher --id p1 --config configs/pub1.conf
```

```bash
./run.sh subscriber --id s3 --config configs/sub3-broker3.conf
```

O publisher publica durante aproximadamente 20 segundos. O terminal de `s3`
deve primeiro mostrar a sessão estabelecida e, dois segundos após o arranque
do subscriber, `Subscrição temporizada`. Depois dessa ação, `s3` deve registar
publicações que ainda estão a ser emitidas. Não se espera que receba as
publicações anteriores à subscrição. Repor as linhas `subscribe` originais no
fim do teste.

### Reconexão de peer e reenvio de pendências

Este teste interrompe apenas os datagramas EventCast de `broker2` para
`broker1`, deixando a sessão TCP disponível para demonstrar a deteção da falta
de ACK, o encerramento/religação do peer e o reenvio de pendências. Requer
`iptables` nos nós CORE.

Iniciar os três brokers e `s3` como no primeiro cenário. No nó `broker2`,
adicionar uma regra que descarta apenas UDP de EventCast destinado a
`broker1`:

```bash
sudo iptables -I OUTPUT 1 -p udp -d 10.0.3.20 \
  --sport 7311 --dport 7311 -j DROP
```

Iniciar `pub1`. No terminal de `broker1`, esperar pela mensagem de peer que
não confirmou após o limite de retransmissões e pela indicação de uma nova
sessão com `broker2`. Assim que a nova sessão aparecer, remover a regra no nó
`broker2`:

```bash
sudo iptables -D OUTPUT -p udp -d 10.0.3.20 \
  --sport 7311 --dport 7311 -j DROP
```

O broker deve confirmar as pendências após a reconexão. `s3` deve terminar com
200 IDs únicos, sem publicações perdidas nem duplicadas no registo G2:

```bash
wc -l /tmp/tp2/pub1.log /tmp/tp2/sub3.log
awk '{print $4}' /tmp/tp2/sub3.log | sort -n | uniq -d
awk '{print $4}' /tmp/tp2/sub3.log | sort -n | uniq | wc -l
```

Esperado: 200 linhas no publisher e no subscriber, nenhuma saída para IDs
duplicados e 200 IDs únicos. Se `iptables` não estiver disponível, não executar
este cenário com uma regra global de perda: isso também pode interromper a
sessão de controlo TCP e não isola a falha de ACK pretendida.

No fim de cada cenário, terminar os processos com `Ctrl+C`, remover regras
temporárias e repor as configurações originais. O campo `publisher_id` usado
no protocolo entre brokers não altera o formato dos ficheiros de registo:
cada linha continua a ter exatamente `<timestamp_ms> <id> <topico>
<message_id>`, conforme o enunciado, §5.2, p. 8.