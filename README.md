# MPComm

Trabalho de Sistemas Distribuídos sobre o [MPComm](https://github.com/professorfabio/MPComm) do
professor. Este repositório é uma cópia integral do original, com o histórico dele preservado, e as
mudanças estão nos commits seguintes. A Parte 1 melhorou os protocolos de comunicação, a Parte 2 deu
significado às mensagens (os peers passaram a manter um banco replicado, e cada mensagem é um comando
sobre esse banco) e a Parte 3 fez todas as réplicas aplicarem os comandos na mesma ordem, com multicast
totalmente ordenado.

Integrantes: Cauê Filipe de Siqueira Pereira e Caio Souza Coelho Gonzaga.

O MPComm é uma demonstração de comunicação multicast sem coordenação. Um conjunto de peers envia
mensagens numeradas a todos os outros, em intervalos aleatórios, e um servidor de comparação recolhe a
ordem em que cada peer recebeu as mensagens e compara essas ordens. Nesta parte, todas as interações
cliente-servidor, que usavam sockets TCP com pickle, passaram a usar RPC (gRPC). O multicast entre os
peers continua em sockets UDP, mas agora trata a perda de mensagens, com confirmação e retransmissão, e
entrega as mensagens de cada remetente na ordem em que ele as enviou.

## Arquitetura

O sistema continua com os mesmos três programas do original:

- `GroupMngr.py`: gerenciador de grupo. Guarda os endereços dos peers que se registraram e devolve a
  lista quando pedida.
- `comparisonServer.py`: coordena o experimento. Pergunta quantas mensagens cada peer deve enviar,
  dá a largada a cada peer, recebe os logs de mensagens recebidas e compara.
- `peerCommunicatorUDP.py`: peer. Espera a largada, troca handshakes com os outros peers, envia as
  mensagens por multicast, registra as que recebe e manda o log para o servidor de comparação.

Desde a Parte 2, o peer usa dois módulos novos: `reliableMulticast.py`, com a comunicação em grupo
confiável e FIFO, e `bank.py`, com a aplicação (ver [Parte 2](#parte-2-banco-replicado)). Na Parte 3
entrou o `totalOrderMulticast.py`, com a ordem total (ver [Parte 3](#parte-3-ordem-total)).

A tabela mostra cada interação antes e depois desta parte:

| Interação | Original | Parte 1 |
|---|---|---|
| Peer se registra no gerenciador de grupo | TCP, pedido `{"op": "register"}` | `GroupManager.Register` |
| Peer e servidor de comparação pedem a lista de peers | TCP, pedido `{"op": "list"}` | `GroupManager.ListPeers` |
| Servidor de comparação encerra o gerenciador | TCP, pedido `{"op": "stop"}` | `GroupManager.Stop` |
| Servidor de comparação dá a largada a cada peer | TCP, o peer escutava na `PEER_TCP_PORT` | `Peer.Start` |
| Peer envia o log ao servidor de comparação | TCP, lista em pickle | `ComparisonServer.SendLog` |
| Peers trocam handshakes, mensagens e aviso de fim | UDP, sem tratamento | UDP com confirmação, retransmissão e ordem FIFO |

Um experimento funciona assim: o servidor de comparação lê o número de mensagens, pede a lista ao
gerenciador de grupo e chama `Start` em cada peer, passando o ID do peer (a posição dele na lista) e o
número de mensagens. Cada peer envia um `READY` a todos, espera o `READY` de todos os peers (incluindo
o próprio), envia suas mensagens numeradas de 0 a n-1 com intervalos aleatórios de 10 a 100 ms e por
fim um aviso de fim. Quando recebe o aviso de fim de todos, grava `logfile<ID>.log` e chama `SendLog`.
Depois de receber os logs de todos os peers, o servidor de comparação mostra o resultado e pergunta de
novo. Com 0, ele chama `Start` com 0 mensagens, o que encerra os peers, e depois `Stop` no gerenciador
de grupo.

## Parte 1a: RPC no lugar de sockets

As interfaces estão em `MPComm.proto`, com três serviços: `GroupManager` (`Register`, `ListPeers` e
`Stop`), `ComparisonServer` (`SendLog`) e `Peer` (`Start`). Cada processo é servidor do seu serviço e
cliente dos serviços dos outros.

No `GroupMngr.py`, o laço de `accept` com a escolha da operação pelo campo `op` virou uma classe com um
método por RPC. Como o gRPC atende as chamadas em várias threads, a lista de membros é protegida por um
lock. O `Stop` sinaliza um `threading.Event` e a thread principal desliga o servidor.

No `comparisonServer.py`, o `SendLog` só coloca o log recebido em uma fila, e a thread principal tira
da fila um log por peer antes de comparar. Os logs chegam com o ID do peer, então ficam indexados por
ele.

No peer, a espera pela largada era um `accept` na `PEER_TCP_PORT`. Agora o peer sobe um servidor gRPC
com o serviço `Peer`, e o `Start` coloca o ID e o número de mensagens em uma fila que a thread principal
lê. Ao terminar, o peer chama `rpc_server.stop(1).wait()`, para que a resposta do último `Start`
chegue ao servidor de comparação antes de o processo sair.

Em `constMP.py`, `PEER_TCP_PORT` e `GROUPMNGR_TCP_PORT` viraram `PEER_RPC_PORT` e `GROUPMNGR_PORT`, e `N`
virou `N_PEERS`. Para o item (b) entrou o `RETRANSMIT_TIMEOUT`, o tempo (0,3 s) que o peer espera
pela confirmação de uma mensagem antes de reenviá-la. O peer também aceita, como argumento opcional, o IP com que deve se registrar. Sem o
argumento, ele continua usando o IP público obtido no ipify, como no original.

### Comparação entre sockets e RPC

Vantagens do RPC, a partir do que mudou no código:

- A interface entre os processos fica explícita em um arquivo só, o `MPComm.proto`, e os stubs são
  gerados a partir dele. No original o protocolo era implícito: um dicionário em pickle com um campo
  `op`, que cliente e servidor tinham que interpretar igual. O `register` não tinha resposta e uma
  operação desconhecida caía em um `pass`, sem resposta para o cliente. Com gRPC toda chamada tem
  resposta ou um erro com código de status (`UNAVAILABLE`, por exemplo, quando o servidor não está no
  ar).
- O gRPC cuida do enquadramento das mensagens. O original lia cada mensagem com um único `recv` de
  tamanho fixo (`recv(2048)`, `recv(32768)`), supondo que a mensagem inteira chega em uma leitura e cabe
  no buffer. Com 6 peers e 1000 mensagens por peer, o log em pickle tem 40.490 bytes e não cabe no
  `recv(32768)` do servidor de comparação, então o `pickle.loads` receberia a mensagem cortada. Com gRPC
  o mesmo log (39.220 bytes em protobuf) chegou inteiro no teste com 1000 mensagens, e o limite padrão
  é de 4 MB por mensagem.
- Cada interação ficou menor e parece uma chamada local, como
  `group_manager.ListPeers(MPComm_pb2.Empty())`, sem `connect`, `send`, `recv`, `close` e pickle em
  cada ponto do código.
- O servidor gRPC atende várias chamadas ao mesmo tempo com um pool de threads, enquanto o gerenciador
  de grupo original atendia uma conexão por vez no laço de `accept`.
- Protobuf só carrega dados e não depende da linguagem. O pickle só funciona entre programas em Python
  e, ao decodificar bytes vindos da rede, pode executar código escolhido por quem os enviou. Isso deixou
  de acontecer nas interações que passaram para gRPC; o multicast em UDP manteve o pickle do original.

Desvantagens:

- O sistema passou a depender de bibliotecas externas (`grpcio` e `grpcio-tools`) e de um passo de
  geração de código. Qualquer mudança em uma mensagem exige gerar os stubs de novo em todas as máquinas.
- Há mais camadas entre o programa e a rede (protobuf, HTTP/2, conexões mantidas pelo canal e threads
  do servidor). Para mensagens pequenas como o sinal de largada, isso é mais custo do que um `send` em
  um socket TCP.
- O controle do fluxo fica com o framework. O peer, que antes chamava `accept` no momento em que queria
  esperar a largada, agora mantém um servidor gRPC em outras threads e precisa de uma fila para passar a
  largada à thread principal. O encerramento também ficou mais delicado, porque o processo não pode sair
  antes de o gRPC enviar a resposta do último `Start`.
- O tráfego é binário sobre HTTP/2, o que dificulta inspecionar as mensagens na rede. O modelo de RPC
  também é ponto a ponto e de pedido e resposta, então não serve para o multicast entre os peers, que
  continua em UDP.

## Parte 1b: perda de mensagens e ordem FIFO

### O problema na versão original

O multicast entre os peers era feito com `sendto` em UDP para cada peer, sem nenhum tratamento. Como o
UDP não garante entrega nem ordem, vários problemas podiam acontecer. Um `READY` perdido deixava todos
os peers esperando para sempre pelo handshake que faltava. Um aviso de fim `(-1, -1)` perdido impedia o
peer de sair do laço e de mandar o log. Uma mensagem de dados perdida simplesmente sumia do log, e
mensagens do mesmo remetente podiam ser registradas fora da ordem de envio, já que o `run_local.sh`
aplica atraso variável e reordena pacotes. Além disso, o laço de handshake lia o socket e descartava
tudo o que não era `READY`, então mensagens de dados que chegavam antes do último `READY` se perdiam
mesmo sem perda na rede. Em um teste de duas rodadas sem perda, os logs da segunda rodada ficaram com
298 a 300 mensagens em vez de 300.

### Multicast com números de sequência

Tudo o que o peer envia aos outros (`READY`, dados e aviso de fim) passa pela função `multicast`. Ela
dá à mensagem o próximo número de sequência do remetente, monta o pacote `('MSG', sender, seq, content)`
com pickle e envia a todos os peers, inclusive ao próprio. Para cada destino, o par `(peer_ip, seq)`
entra em uma tabela de pacotes sem confirmação, junto com o pacote e o horário de envio. A tabela é
protegida por um lock, e a inserção acontece antes do envio, dentro do lock, para que uma confirmação
muito rápida não chegue antes de a entrada existir.

O conteúdo das mensagens passou a ser `'READY'`, o número da mensagem (um inteiro) ou `'STOP'`, que
substitui o antigo `(-1, -1)`.

### Retransmissão

A thread `retransmit_loop` roda durante toda a vida do peer. A cada `RETRANSMIT_TIMEOUT / 2`, ela
percorre a tabela e reenvia os pacotes que estão sem confirmação há mais de `RETRANSMIT_TIMEOUT`,
atualizando o horário de envio. Cada reenvio aparece na saída como
`Retransmitting message <seq> to <ip>`. Um pacote só sai da tabela quando chega a confirmação daquele
destino, então ele é reenviado quantas vezes for preciso, tanto quando o pacote se perde quanto quando
a confirmação se perde.

### Recepção

A thread `receive_loop` também é iniciada quando o programa começa e lê o socket durante toda a vida do
peer. Para cada pacote recebido:

1. Se for `('ACK', seq)`, remove `(ip de origem, seq)` da tabela de pacotes sem confirmação.
2. Se for uma mensagem, responde `('ACK', seq)` ao endereço de origem. Isso é feito sempre, mesmo para
   mensagens repetidas, porque uma repetição normalmente significa que o ACK anterior se perdeu.
3. Descarta a mensagem se `seq` for menor que o próximo número esperado daquele remetente (ela já foi
   entregue) ou se ela já estiver guardada.
4. Se `seq` for maior que o esperado, a mensagem chegou adiantada: fica guardada e aparece na saída
   como `Holding back message <seq> from process <sender> while waiting for <esperado>`.
5. Se for a esperada, ela é entregue, junto com as seguintes que já estavam guardadas, em ordem, em uma
   fila de mensagens entregues.

Assim, a aplicação vê as mensagens de cada remetente na ordem de envio, sem buracos e sem repetição.

### Um socket só

Na versão original o peer enviava por um socket e recebia por outro. Agora há um único socket UDP,
ligado à `PEER_UDP_PORT`, usado para enviar e receber. Com isso, o endereço de origem de toda mensagem
é a porta do peer que a enviou, e o ACK mandado de volta para esse endereço chega à thread de recepção
dele. Com dois sockets, o ACK iria para a porta efêmera do socket de envio, que ninguém lê.

### A sequência não recomeça a cada rodada

Os números de sequência continuam de uma rodada para a outra. Se recomeçassem do zero, uma
retransmissão atrasada da rodada anterior poderia ser confundida com uma mensagem nova da rodada
seguinte. Como a sequência só cresce, essa retransmissão é apenas uma mensagem repetida e é descartada.
Também pode acontecer de um peer receber o `READY` de outro antes de receber o próprio `Start`. Como a
thread de recepção já está rodando, esse `READY` é entregue normalmente e fica na fila até a thread da
rodada começar a ler.

### O laço da rodada

A aplicação só lê da fila de mensagens entregues. A cada rodada, a thread `handle_messages` trata tudo
em um único laço: conta os `READY` e, quando chega a `N_PEERS`, sinaliza um `threading.Event`, que a
thread principal espera antes de enviar os dados (no lugar da espera ativa
`while handshake_count < N_PEERS: pass`); conta os `STOP` até `N_PEERS`; e registra as mensagens de
dados como `(sender, number)`. Como o `READY` é a primeira mensagem de cada remetente na rodada e o
`STOP` é a última, a ordem FIFO garante que nenhum dado de um remetente é entregue antes do `READY` dele
ou depois do `STOP` dele. Por isso nenhuma mensagem de dados é descartada durante o handshake, como
acontecia no original. No fim, a thread grava `logfile<ID>.log` e chama `SendLog`, como antes.

### Novas métricas no servidor de comparação

Antes da métrica original, o servidor de comparação mostra, para cada peer,
`Peer <id>: <n> lost messages, <m> FIFO violations`. As mensagens perdidas são `N_PEERS * n_msgs`
menos o número de mensagens distintas no log. Uma violação FIFO é uma mensagem registrada depois de
outra de número maior do mesmo remetente.

A métrica original, `unordered message rounds`, não mudou e continua acima de zero. Ela compara a
posição j do log de cada peer, ou seja, verifica se todos receberam as mensagens na mesma ordem global.
A ordem FIFO vale só por remetente: duas mensagens de remetentes diferentes ainda podem chegar em
ordens diferentes a peers diferentes. Garantir a mesma ordem para todos é ordenação total, que fica
para a Parte 3.

## Parte 2: banco replicado

Até a Parte 1, as mensagens eram só números, sem significado. Na Parte 2 elas passaram a ser comandos de
uma aplicação: os peers mantêm um **banco replicado**, e a ordem em que cada réplica aplica os comandos
decide o saldo das contas.

### A aplicação

Cada peer é uma agência de um banco e guarda uma réplica completa dele, com o saldo de todas as contas de
todas as agências. Cada agência é dona de três contas (`AG<id>-0`, `AG<id>-1` e `AG<id>-2`), e só ela
emite comandos sobre essas contas. Todo comando é enviado por multicast a todas as réplicas, inclusive à
da própria agência, e cada réplica aplica o comando quando a camada de comunicação o entrega. Assim
qualquer agência consulta o saldo de qualquer conta na própria réplica, sem acessar a rede, e o histórico
das contas de uma agência continua nas outras se ela cair.

Os comandos são:

| Comando | O que faz | Resultado |
|---|---|---|
| `OPEN conta` | abre a conta com saldo zero | `OK` ou `ERROR account exists` |
| `DEPOSIT conta valor` | soma o valor ao saldo | `balance <saldo>` |
| `WITHDRAW conta valor` | subtrai o valor, se houver saldo | `balance <saldo>` ou `DENIED insufficient funds` |
| `INTEREST conta pct` | aplica juros: saldo × (100 + pct) / 100 | `balance <saldo>` |
| `FEE conta valor` | cobra uma tarifa, sem deixar o saldo negativo | `balance <saldo>` |
| `BALANCE conta` | consulta o saldo | `balance <saldo>` |

Qualquer comando sobre uma conta que ainda não foi aberta resulta em `ERROR no such account`. Os valores
são inteiros em centavos, e os juros usam divisão inteira, para que todas as réplicas façam exatamente a
mesma conta.

O experimento continua o mesmo do ponto de vista do servidor de comparação: ele pergunta quantas
mensagens cada peer deve enviar e dá a largada. Cada peer então gera esse número de comandos aleatórios
sobre as próprias contas (o primeiro é sempre a abertura de `AG<id>-0`, e as outras duas contas são
abertas ao longo da rodada), com os mesmos intervalos aleatórios de 10 a 100 ms. Cada mensagem de dados
passou a ser o par `(número, comando)`. O banco não é zerado entre rodadas, como um banco de verdade.

A saída de cada peer mostra cada comando aplicado e o resultado, por exemplo:

```
Applied command 0 from process 0: OPEN AG0-0 -> OK
Applied command 1 from process 0: DEPOSIT AG0-0 3800 -> balance 38.00
Applied command 1 from process 3: BALANCE AG3-0 -> balance 0.00
Applied command 5 from process 3: WITHDRAW AG3-0 3000 -> DENIED insufficient funds
```

### Por que a ordem é crítica

Os comandos sobre uma mesma conta não comutam. Suponha que a conta `AG2-0` tem R$ 100,00 e a agência 2
envia `DEPOSIT 5000` e depois `WITHDRAW 12000`:

| Ordem aplicada | Depósito | Saque | Saldo final |
|---|---|---|---|
| a de envio | 150,00 | aceito | 30,00 |
| invertida | 150,00 (depois do saque) | negado, só havia 100,00 | 150,00 |

Com juros acontece o mesmo: depósito de R$ 50,00 seguido de 5% de juros sobre R$ 100,00 dá R$ 157,50;
juros antes do depósito dá R$ 155,00. Se duas réplicas aplicarem os mesmos comandos em ordens diferentes,
elas passam a discordar do saldo, e um saque pode ser aceito em uma réplica e negado em outra.

Na rede emulada, isso acontece o tempo todo: com atraso variável de 40 ms e retransmissões, cada peer
recebe centenas de mensagens adiantadas por rodada (as linhas `Holding back` na saída).

### Por que a ordem FIFO basta aqui, e quando não bastaria

Cada conta tem um único escritor, a agência dona dela. Comandos de agências diferentes mexem em contas
diferentes e, por isso, comutam: aplicar um depósito em `AG0-0` antes ou depois de um saque em `AG3-1`
leva ao mesmo estado. A única ordem que importa é a dos comandos de uma mesma agência, e é exatamente essa
que a ordem FIFO da Parte 1b garante. Por isso todas as réplicas terminam com o mesmo estado, mesmo com a
métrica `unordered message rounds` acima de zero (as réplicas recebem os comandos de agências diferentes
intercalados de formas diferentes).

O mesmo vale para as consultas: um `BALANCE` enviado pela agência dona é aplicado, em toda réplica, depois
de todos os comandos anteriores dela, então todas as réplicas respondem o mesmo saldo.

O limite está em operações que envolvem contas de agências diferentes, como uma transferência de
`AG0-0` para `AG3-1`. O crédito em `AG3-1` viria da agência 0, enquanto os saques em `AG3-1` vêm da
agência 3. Esses comandos não comutam e vêm de remetentes diferentes, então a ordem FIFO não os ordena:
uma réplica poderia aplicar o crédito antes de um saque e outra depois, e o saque seria aceito em uma e
negado na outra. Para isso seria preciso a ordem total, que é o tema da Parte 3. Por esse motivo a
aplicação desta parte não tem transferências.

### Como o resultado é verificado

Cada peer mantém dois bancos:

- o **banco de verdade**, que aplica os comandos na ordem em que a camada de multicast os entrega (ordem
  FIFO por remetente);
- um **banco sem a fila de espera**, que aplica cada comando no instante em que ele chega pela primeira
  vez, já com retransmissão e descarte de repetições, mas sem esperar as mensagens que faltam. É o que
  aconteceria sem a fila de espera da Parte 1b.

No fim da rodada, o peer manda ao servidor de comparação, além do log, o resultado de cada comando nos
dois bancos, um resumo (hash SHA-256) do estado final de cada banco e os saldos do banco de verdade. O
servidor de comparação mostra, além das métricas da Parte 1:

```
Replicated bank, FIFO delivery: <n> distinct final state(s) among 6 replicas, <d> of <c> commands with divergent results
Replicated bank, arrival order: <n> distinct final state(s) among 6 replicas, <d> of <c> commands with divergent results
Balances at replica 0:
  AG0-0: 76.66
  ...
```

Um estado distinto só pode aparecer se alguma réplica aplicou comandos em outra ordem. Um comando com
resultado divergente é um comando que não teve o mesmo resultado em todas as réplicas. Como o resultado
inclui o saldo depois do comando, uma única inversão muda o resultado de todos os comandos seguintes
daquela conta naquela réplica.

### Melhorias na arquitetura

O código do peer foi dividido em camadas:

```mermaid
flowchart TB
    P["peerCommunicatorUDP.py<br/>largada, handshake e fim da rodada,<br/>geração dos comandos e envio do log"]
    B["bank.py<br/>Bank (réplica e comandos) e CommandGenerator"]
    M["reliableMulticast.py<br/>ReliableMulticast: sequência, ACK,<br/>retransmissão e fila FIFO"]
    U["socket UDP"]
    G["gRPC<br/>GroupManager, ComparisonServer, Peer"]
    P --> B
    P --> M
    P --> G
    M --> U
```

- `reliableMulticast.py`: a comunicação em grupo da Parte 1b, que estava espalhada em variáveis globais e
  funções do peer, virou a classe `ReliableMulticast`, sem mudança de comportamento. O método `deliver`
  agora devolve também o número de sequência, e a classe aceita uma função `on_arrival`, chamada na
  primeira chegada de cada mensagem (é por ela que o banco sem a fila de espera é alimentado). O buffer de
  recepção passou de 1024 para 4096 bytes, porque as mensagens agora carregam comandos. Na Parte 3, a
  ordem total pode ser implementada nessa camada sem mexer no banco.
- `bank.py`: a aplicação, sem nenhum código de rede. O `Bank` só sabe aplicar um comando e resumir o
  próprio estado, e o `CommandGenerator` gera os comandos de uma agência.
- `peerCommunicatorUDP.py`: só liga as duas camadas e conversa com os servidores por gRPC.
- As chamadas gRPC do peer (`Register`, `ListPeers` e `SendLog`) e o `Start` do servidor de comparação
  passaram a usar `wait_for_ready=True`. Em um teste da Parte 1 com 20% de perda, o primeiro `Register`
  de um peer falhou com "No route to host" (a resolução de endereço ARP se perdeu na rede emulada), o peer
  terminou com erro e o experimento ficou esperando para sempre. Com `wait_for_ready`, a chamada espera o
  canal ficar disponível em vez de falhar na primeira tentativa.
- O `MPComm.proto` ganhou os campos novos do log: em `LoggedMessage`, o comando e os dois resultados; em
  `MessageLog`, os dois resumos de estado e a lista de saldos (`AccountBalance`).

### Resultado da Parte 2

Com `./run_local.sh` (6 peers, atraso de 50 ms com variação de 40 ms e 10% de perda) e 100 comandos por
peer, o servidor de comparação mostrou:

```
Peer 0: 0 lost messages, 0 FIFO violations
Peer 1: 0 lost messages, 0 FIFO violations
Peer 2: 0 lost messages, 0 FIFO violations
Peer 3: 0 lost messages, 0 FIFO violations
Peer 4: 0 lost messages, 0 FIFO violations
Peer 5: 0 lost messages, 0 FIFO violations
Found 99 unordered message rounds
Replicated bank, FIFO delivery: 1 distinct final state(s) among 6 replicas, 0 of 600 commands with divergent results
Replicated bank, arrival order: 6 distinct final state(s) among 6 replicas, 537 of 600 commands with divergent results
```

Todos os testes:

| Cenário | Comandos | Com ordem FIFO | Na ordem de chegada | Retransmissões por peer | Mensagens guardadas por peer |
|---|---|---|---|---|---|
| 10% de perda | 600 (100 por peer) | 1 estado, 0 divergentes | 6 estados, 537 divergentes | 106 a 135 | 212 a 315 |
| 20% de perda, 1ª rodada | 300 (50 por peer) | 1 estado, 0 divergentes | 6 estados, 266 divergentes | 413 a 473 nas duas rodadas | 499 a 535 nas duas rodadas |
| 20% de perda, 2ª rodada | 600 (100 por peer) | 1 estado, 0 divergentes | 6 estados, 584 divergentes | | |
| 10% de perda | 6000 (1000 por peer) | 1 estado, 0 divergentes | 6 estados, 5947 divergentes | 1125 a 1220 | 2493 a 2638 |

Em todos os testes, nenhuma mensagem se perdeu, não houve violação FIFO, todos os processos terminaram
sozinhos e cada peer aplicou todos os comandos (900 nas duas rodadas do teste com 20%). Com a ordem FIFO,
as seis réplicas terminaram sempre com o mesmo estado e responderam igual a todos os comandos. Sem a fila
de espera, as seis réplicas terminaram com seis estados diferentes em todos os testes.

## Parte 3: ordem total

Na Parte 2, a ordem FIFO bastava porque cada conta tinha um único escritor. Na Parte 3, os peers passaram
a entregar as mensagens em **ordem total**: todas as réplicas aplicam todos os comandos na mesma ordem,
seja qual for a agência que os enviou. O mecanismo de coordenação é o multicast totalmente ordenado com
relógios lógicos de Lamport, do Cap. 5 do livro.

### O algoritmo

Cada peer mantém um relógio de Lamport, que é um contador inteiro:

1. Antes de enviar qualquer mensagem, o peer incrementa o relógio e usa o valor como timestamp da
   mensagem.
2. Ao receber uma mensagem com timestamp t, o peer faz relógio = max(relógio, t) + 1.

Para enviar um comando, o peer o envia por multicast a todos os peers, inclusive a si mesmo. Cada peer que
recebe a mensagem a coloca em uma fila local ordenada por (timestamp, ID do remetente) e envia por
multicast, a todos, um ACK dessa mensagem. Uma mensagem só é entregue à aplicação quando está no início
da fila e já tem o ACK de todos os peers, incluindo o do próprio peer. Dois peers podem usar o mesmo
timestamp, e por isso o ID do remetente desempata. Assim, a ordem por (timestamp, remetente) é a mesma em
todas as réplicas.

### Por que todas as réplicas entregam na mesma ordem

O algoritmo supõe que as mensagens não se perdem e que as mensagens de um mesmo remetente chegam na ordem
em que foram enviadas. É o que a camada da Parte 1b garante, então a ordem total foi construída em cima
dela, sem mudar nada nela.

Suponha que um peer entrega a mensagem m, de timestamp t. Ele já recebeu o ACK de m de cada peer q. Esse
ACK foi enviado depois de q receber m, então tem timestamp maior que t, e tudo o que q enviar depois dele
terá timestamp maior ainda. Uma mensagem de q com timestamp menor que t, portanto, foi enviada antes do ACK
e, pela ordem FIFO, chegou antes dele. Quando os ACKs de todos os peers chegam, todas as mensagens com
timestamp menor que t já estão na fila e saem dela antes de m. Isso vale em todos os peers, então todos
entregam as mensagens na ordem crescente de (timestamp, remetente).

### Exemplo

O diagrama mostra só o que chega ao P1. A mensagem A, do P0, tem timestamp 5 e chega primeiro. A mensagem
B, do P2, tem timestamp 3 e chega depois. Mesmo assim o P1 entrega B antes de A, como todos os outros
peers. As mensagens e os ACKs também vão para os outros peers e para o próprio remetente, e o ACK que o P1
manda a si mesmo conta entre os três.

```mermaid
sequenceDiagram
    participant P0
    participant P1
    participant P2
    P0->>P1: A, timestamp 5
    Note over P1: fila: A(5)
    P1-->>P0: ACK de A
    P1-->>P2: ACK de A
    P2->>P1: B, timestamp 3
    Note over P1: fila: B(3), A(5)
    P1-->>P0: ACK de B
    P1-->>P2: ACK de B
    P0-->>P1: ACK de B
    P2-->>P1: ACK de B
    Note over P1: B está no início e tem os 3 ACKs: entrega B
    P0-->>P1: ACK de A
    P2-->>P1: ACK de A
    Note over P1: A está no início e tem os 3 ACKs: entrega A
```

A não pode receber todos os ACKs antes de B chegar ao P1. O ACK de A enviado pelo P2 tem timestamp maior
que 5, então o P2 enviou B antes dele, e pela ordem FIFO B chega antes desse ACK.

### Arquitetura

A ordem total é uma camada nova entre o peer e a camada FIFO:

```mermaid
flowchart TB
    P["peerCommunicatorUDP.py<br/>largada, handshake e fim da rodada,<br/>geração dos comandos e envio do log"]
    B["bank.py<br/>Bank (réplica e comandos) e CommandGenerator"]
    T["totalOrderMulticast.py<br/>TotalOrderMulticast: relógio de Lamport,<br/>fila por timestamp e ACKs"]
    M["reliableMulticast.py<br/>ReliableMulticast: sequência, ACK,<br/>retransmissão e fila FIFO"]
    U["socket UDP"]
    G["gRPC<br/>GroupManager, ComparisonServer, Peer"]
    P --> B
    P --> T
    T --> M
    P --> G
    M --> U
```

### Implementação

- `TotalOrderMulticast` recebe um `ReliableMulticast` e envia por ele dois tipos de mensagem:
  `('DATA', timestamp, conteúdo)` e `('ACK', timestamp, (timestamp da mensagem, remetente))`. O ACK da
  ordem total é uma mensagem do grupo, enviada a todos. Ele é diferente do ACK da Parte 1b, que confirma um
  pacote só para quem o enviou e não sobe para as camadas de cima. Cada mensagem é identificada por
  (timestamp, remetente), um par que não se repete, já que o relógio de cada remetente só cresce.
- A thread `receive_loop` lê as mensagens que a camada FIFO entrega e atualiza o relógio. Uma mensagem de
  dados entra na fila, que é um heap ordenado por (timestamp, remetente), e o peer responde com o ACK dela.
  Um ACK entra no conjunto de ACKs da mensagem a que se refere. Esse ACK pode chegar antes da própria
  mensagem, quando vem de um terceiro peer que a recebeu primeiro. Depois de cada mensagem recebida, a
  thread entrega, em ordem, as mensagens do início da fila que já têm os ACKs de todos.
- O peer envia comandos pela thread principal, enquanto a thread de recepção envia os ACKs. O timestamp e
  o número de sequência FIFO são atribuídos dentro do mesmo lock. Sem isso, uma thread poderia pegar o
  timestamp 8 e a outra o 9 e a mensagem 9 ganhar o número de sequência menor. Os outros peers receberiam
  as mensagens desse remetente fora da ordem dos timestamps, e o argumento acima deixaria de valer.
- Para enviar ACKs, a camada precisa do ID do peer e da lista de peers, que só são conhecidos no primeiro
  `Start`. Até lá, a thread de recepção espera (`join`). A camada FIFO continua recebendo e confirmando os
  pacotes, que ficam na fila dela.
- `READY`, comandos e `STOP` passam todos pela ordem total. Um peer só envia comandos depois de entregar
  todos os `READY`, então todo comando tem timestamp maior que o de todos os `READY` e nenhum é entregue
  antes do handshake terminar. O `STOP` é a última mensagem de cada peer na rodada, então, quando os
  `N_PEERS` `STOP` foram entregues, todos os comandos da rodada também foram.
- O banco de verdade agora aplica os comandos na ordem total. Para comparação, o banco na ordem de chegada
  da Parte 2 deu lugar a um banco na ordem FIFO, que é a garantia da parte anterior. Esse banco aplica cada
  comando quando a camada FIFO o entrega à camada de ordem total (a função `on_fifo_delivery`). Com isso,
  a função `on_arrival` do `ReliableMulticast` saiu, e no `MPComm.proto` os campos `arrival_order_*`
  viraram `fifo_order_*`.
- Cada linha `Applied command` mostra o timestamp do comando. No fim da rodada, o peer mostra o tempo
  médio entre a entrega FIFO de um comando e a entrega dele na ordem total.
- O servidor de comparação mostra o número de ordens de entrega distintas entre as réplicas, comparando os
  logs inteiros. A métrica original, `unordered message rounds`, só compara as primeiras posições dos logs
  e não olha o último peer. As linhas do banco passaram a comparar a ordem total com a ordem FIFO.

### Custo

Com só a ordem FIFO, cada comando gera um multicast, ou seja, N pacotes. Com a ordem total, cada comando
gera o multicast do comando e um multicast de ACK de cada peer: N + N² pacotes, 42 com 6 peers, sem contar
as confirmações e retransmissões da Parte 1b.

A espera também aumenta. Com 100 comandos por peer, o tempo médio entre a entrega FIFO de um comando e a
entrega na ordem total foi de 102 a 104 ms sem perda e de 964 ms a 1,01 s com 10% de perda. Um comando só
sai da fila com o ACK de todos os peers. Se um desses ACKs se perde, ou se perde qualquer mensagem enviada
antes dele pelo mesmo peer, que segura o ACK na fila FIFO, o comando espera a retransmissão (0,3 s). No
teste com 10% de perda, cada peer fez de 787 a 902 retransmissões, contra 101 a 129 no mesmo teste da
Parte 1.

### Resultado do mecanismo

Com `./run_local.sh` (10% de perda) e 100 comandos por peer:

```
Found 0 unordered message rounds
Found 1 distinct delivery order(s) among 6 replicas
Replicated bank, total order delivery: 1 distinct final state(s) among 6 replicas, 0 of 600 commands with divergent results
Replicated bank, FIFO delivery: 1 distinct final state(s) among 6 replicas, 0 of 600 commands with divergent results
```

As seis réplicas entregaram os 600 comandos exatamente na mesma ordem, o que não acontecia nas Partes 1 e
2 (99 `unordered message rounds`). Com os comandos da Parte 2, a ordem FIFO também chega a um único
estado, porque cada conta continua com um único escritor.

### Transferências entre agências

Com a ordem total, a aplicação ganhou o comando que faltava na Parte 2:

| Comando | O que faz | Resultado |
|---|---|---|
| `TRANSFER origem destino valor` | tira o valor da conta de origem, que é da própria agência, e soma na conta de destino, de outra agência | `balance <saldo da origem>`, `DENIED insufficient funds` ou `ERROR no such destination account` |

O `CommandGenerator` passou a receber o número de agências, e 15% dos comandos que ele gera são
transferências de uma conta da agência para uma conta de outra agência, escolhida ao acaso. A conta de
destino pode ainda não ter sido aberta pela agência dona dela, e nesse caso a transferência resulta em
`ERROR no such destination account` e o valor fica na origem. Os outros comandos ficaram um pouco menos
frequentes para abrir espaço para as transferências.

Com a transferência, duas agências passam a escrever na mesma conta: a dona, com depósitos, saques, juros
e tarifas, e a agência que transfere, com o crédito. Suponha que a conta `AG3-1` tem R$ 100,00, a agência
0 transfere R$ 50,00 para ela e a agência 3 saca R$ 120,00 dela:

| Ordem aplicada | Transferência | Saque | Saldo final de `AG3-1` |
|---|---|---|---|
| transferência antes | 150,00 | aceito | 30,00 |
| saque antes | 150,00 (depois do saque) | negado, só havia 100,00 | 150,00 |

Os dois comandos vêm de remetentes diferentes, então a ordem FIFO não define qual vem antes, e cada
réplica pode aplicá-los em uma ordem. O mesmo vale para a abertura de uma conta e uma transferência para
ela: se a transferência chega depois do `OPEN`, é aceita; se chega antes, resulta em erro. Com a ordem
total, todas as réplicas aplicam esses comandos na mesma ordem.

### Considerações sobre a garantia de consistência

Os comandos do banco são determinísticos: o resultado depende só do comando e do estado da réplica. Os
valores são inteiros em centavos, os juros usam divisão inteira e o `Bank` não consulta relógio nem
números aleatórios. Todas as réplicas começam com o banco vazio, então, se todas aplicam a mesma sequência
de comandos, passam pelos mesmos estados, dão o mesmo resultado a cada comando e terminam iguais. É a
ideia da replicação de máquina de estados, e o que ela exige da comunicação é que todas as réplicas
recebam os comandos na mesma sequência, que é o que a ordem total garante. A ordem FIFO garante só a
ordem dos comandos de cada agência. Isso bastava enquanto cada conta tinha um único escritor e deixou de
bastar com as transferências.

Em termos do Cap. 7, o resultado é consistência sequencial. Todas as operações, inclusive as consultas
(`BALANCE`), aparecem na mesma ordem para todas as réplicas, e essa ordem respeita a ordem em que cada
agência enviou os seus comandos. Em um dado instante, uma réplica pode estar alguns comandos atrás de
outra, porque cada uma tira um comando da fila quando recebe o último ACK dele, mas nenhuma aplica os
comandos em outra ordem.

#### Experimentos

Para verificar, o sistema rodou com `./run_local.sh` (6 peers, atraso de 50 ms com variação de 40 ms)
em quatro cenários. Em cada rodada, o servidor de comparação compara a réplica que aplica os comandos na
ordem total, que é o banco de verdade, com uma réplica que aplica os mesmos comandos na ordem FIFO, que
era a garantia da Parte 2. Com 10% de perda e 100 comandos por peer, a saída foi:

```
Peer 0: 0 lost messages, 0 FIFO violations
...
Peer 5: 0 lost messages, 0 FIFO violations
Found 0 unordered message rounds
Found 1 distinct delivery order(s) among 6 replicas
Replicated bank, total order delivery: 1 distinct final state(s) among 6 replicas, 0 of 600 commands with divergent results
Replicated bank, FIFO delivery: 6 distinct final state(s) among 6 replicas, 415 of 600 commands with divergent results
```

Todos os testes:

| Cenário | Comandos | Ordens de entrega distintas | Ordem total | Ordem FIFO | Espera média pela ordem total | Retransmissões por peer |
|---|---|---|---|---|---|---|
| sem perda | 600 (100 por peer) | 1 | 1 estado, 0 divergentes | 6 estados, 131 divergentes | 102 a 104 ms | 0 |
| 10% de perda | 600 (100 por peer) | 1 | 1 estado, 0 divergentes | 6 estados, 415 divergentes | 916 ms a 1,02 s | 790 a 858 |
| 20% de perda, 1ª rodada | 300 (50 por peer) | 1 | 1 estado, 0 divergentes | 6 estados, 130 divergentes | 1,31 a 1,49 s | 3009 a 3186 nas duas rodadas |
| 20% de perda, 2ª rodada | 600 (100 por peer) | 1 | 1 estado, 0 divergentes | 6 estados, 583 divergentes | 1,32 a 1,56 s | |
| 10% de perda | 6000 (1000 por peer) | 1 | 1 estado, 0 divergentes | 6 estados, 5784 divergentes | 1,07 a 1,13 s | 8106 a 8356 |

O que os testes mostram:

- Em todos os testes, as seis réplicas entregaram os comandos exatamente na mesma ordem, e o banco na
  ordem total terminou com um único estado, sem nenhum comando com resultado divergente. Nenhuma mensagem
  se perdeu, não houve violação FIFO e todos os processos terminaram sozinhos.
- Na ordem FIFO, as seis réplicas terminaram com seis estados diferentes em todos os testes, até sem
  perda de pacotes. A variação do atraso já basta para que comandos de agências diferentes cheguem em
  ordens diferentes a cada réplica.
- No teste com 10% de perda e 100 comandos por peer, houve 80 transferências: 55 aceitas, 20 negadas por
  falta de saldo e 5 para contas ainda não abertas, com o mesmo resultado nas seis réplicas.
- O número de comandos divergentes na ordem FIFO é alto porque o resultado de um comando inclui o saldo
  depois dele. Basta uma inversão para mudar o resultado de todos os comandos seguintes daquela conta
  naquela réplica.

#### Limites do mecanismo

- Uma mensagem só é entregue com o ACK de todos os peers. Se um peer cai ou perde a conexão, o ACK dele
  nunca chega e nenhum peer entrega mais nada. O mecanismo garante a consistência, mas não a
  disponibilidade. O grupo também é fixo (`N_PEERS`), e não há como um peer entrar ou sair no meio do
  experimento.
- O custo é alto: N + N² pacotes por comando, e cada comando espera o ACK do peer mais lento. Com perda
  de pacotes, a espera média passou de 1 s. Até uma consulta paga esse custo, porque passa pelo multicast
  como os outros comandos. Um mecanismo mais leve, com menos trocas de mensagens, é o tema da Parte 4.

## Demonstração da execução

As imagens abaixo são a saída real de uma execução da versão final, com `./run_local.sh` (6 peers, atraso
de 50 ms com variação de 40 ms e 10% de perda) e 100 comandos por peer. A saída de cada programa foi
copiada do terminal e da pasta `logs/` e mostrada no formato de um terminal; as cores só destacam as
linhas comentadas.

### 1. O experimento visto pelo servidor de comparação

![Saída do run_local.sh e do servidor de comparação](docs/img/01-execucao-servidor-comparacao.png)

O script monta a rede emulada, sobe o gerenciador de grupo e os seis peers e espera os seis registros.
Depois, o servidor de comparação pede o número de comandos (100), chama `Start` em cada peer e espera os
seis logs. Quando todos chegam, ele mostra:

- nenhuma mensagem perdida e nenhuma violação FIFO em nenhum peer (Partes 1b e 2);
- `0 unordered message rounds` e `1 distinct delivery order(s)`: as seis réplicas entregaram os 600
  comandos na mesma ordem (Parte 3);
- na ordem total, as seis réplicas terminaram com o mesmo estado e deram o mesmo resultado a todos os
  comandos;
- na ordem FIFO, com os mesmos comandos, as seis réplicas terminaram com seis estados diferentes, por causa
  das transferências entre agências;
- os saldos finais da réplica 0, que são os mesmos nas outras cinco.

Com `0`, o servidor de comparação encerra os peers e o gerenciador de grupo.

### 2. O gerenciador de grupo

![Saída do gerenciador de grupo](docs/img/02-gerenciador-de-grupo.png)

Os seis peers se registram com `Register`. A lista é pedida oito vezes com `ListPeers`: uma vez por peer,
no começo da rodada, e uma vez pelo servidor de comparação em cada uma das duas rodadas (100 comandos e o
encerramento). O `Stop` encerra o gerenciador.

### 3. Um peer no começo da rodada

![Começo da saída do peer 10.0.0.11](docs/img/03-peer-inicio-da-rodada.png)

O peer de IP 10.0.0.11 é o quarto da lista e por isso recebe o ID 3. Algumas coisas que aparecem aqui:

- Antes mesmo da largada (`I am up`), a camada FIFO já recebe mensagens dos outros peers e guarda as que
  chegaram adiantadas (`Holding back ... while waiting for 0`), porque a thread de recepção roda desde o
  início do processo.
- As linhas `Retransmitting` são pacotes sem confirmação depois de 0,3 s, reenviados por causa da perda de
  10%.
- Os `READY` são entregues na ordem total. Por isso os handshakes aparecem na ordem dos timestamps e dos
  IDs (0, 1, 2, 3, 4...), e não na ordem em que os pacotes chegaram.

### 4. A mesma ordem em duas réplicas

![Primeiros comandos aplicados nas réplicas 10.0.0.15 e 10.0.0.13](docs/img/04-mesma-ordem-em-duas-replicas.png)

Os doze primeiros comandos aplicados em duas réplicas diferentes, a do peer 0 (10.0.0.15) e a do peer 2
(10.0.0.13), são iguais, linha por linha: mesmo comando, mesmo timestamp, mesmo resultado. Os comandos
estão em ordem crescente de timestamp. Os dois comandos com timestamp 91 mostram o desempate pelo ID: o
`OPEN AG2-0` do processo 2 vem antes da transferência do processo 3, nas duas réplicas.

A transferência `TRANSFER AG3-1 AG1-2 500` resultou em `ERROR no such destination account` nas duas
réplicas, porque, na ordem total, ela vem antes do `OPEN AG1-2`. Na ordem FIFO, uma réplica poderia receber
o `OPEN` da agência 1 antes e aceitar a transferência, enquanto outra a recusaria.

### 5. Transferências e fim da rodada

![Transferências aplicadas e fim da rodada no peer 10.0.0.15](docs/img/05-transferencias-e-fim-da-rodada.png)

As transferências aparecem com os três resultados possíveis: aceita (com o novo saldo da conta de origem),
negada por falta de saldo e rejeitada porque a conta de destino ainda não foi aberta. No fim da rodada, o
peer mostra a espera média entre a entrega FIFO e a entrega na ordem total (1046 ms nesta execução, por
causa das retransmissões), manda o log ao servidor de comparação e termina sozinho quando recebe o `Start`
com 0 comandos.

## Como executar

Requer Python 3. Na raiz do repositório:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install grpcio grpcio-tools requests
python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. MPComm.proto
```

### Em uma máquina, com rede emulada (Linux ou WSL)

Com o `.venv` ativado:

```bash
./run_local.sh
```

O script cria, sem precisar de root, uma rede isolada com namespaces de rede do Linux: o gerenciador de
grupo e o servidor de comparação ficam em 10.0.0.1 (o endereço que está no `constMP.py`) e cada um dos
`N_PEERS` peers fica em um endereço próprio a partir de 10.0.0.11. Nos pacotes que saem de cada peer, o
`netem` acrescenta atraso de 50 ms com variação de 40 ms, o que faz pacotes chegarem fora de ordem. O
atraso, a variação e a perda de pacotes (`LOSS`, 10% por padrão) podem ser trocados por variáveis de
ambiente:

```bash
LOSS=20% DELAY=80ms JITTER=60ms ./run_local.sh
```

O servidor de comparação roda no terminal e pede o número de mensagens. A saída de cada peer fica em
`logs/peer-<IP>.out`, onde aparecem as linhas `Holding back`, `Retransmitting` e `Applied command`.

### Em máquinas separadas

Como no original: em `constMP.py`, coloque em `SERVER_ADDR` e `GROUPMNGR_ADDR` o IP da máquina dos
servidores e ajuste `N_PEERS`. Libere as portas TCP 5678, 5679 e 5680 e a porta UDP 6789. Na máquina dos
servidores, rode `python3 GroupMngr.py`. Em cada máquina de peer, rode `python3 peerCommunicatorUDP.py`
(o peer se registra com o IP público; para usar outro, passe o IP como argumento). Por último, rode
`python3 comparisonServer.py` na máquina dos servidores.

Para emular perda de pacotes em uma máquina de peer, troque `eth0` pela interface de rede dela, se
for outra:

```bash
sudo tc qdisc add dev eth0 root netem loss 10%
```

## Resultado da Parte 1

Com o código da Parte 1 e `./run_local.sh` (6 peers, atraso de 50 ms com variação de 40 ms e 10% de perda) e 100 mensagens
por peer, o servidor de comparação mostrou:

```
Peer 0: 0 lost messages, 0 FIFO violations
Peer 1: 0 lost messages, 0 FIFO violations
Peer 2: 0 lost messages, 0 FIFO violations
Peer 3: 0 lost messages, 0 FIFO violations
Peer 4: 0 lost messages, 0 FIFO violations
Peer 5: 0 lost messages, 0 FIFO violations
Found 99 unordered message rounds
```

Todos os `logfile*.log` ficaram com 600 mensagens, sem repetição, e todos os processos terminaram
sozinhos. Nesse teste, cada peer fez entre 101 e 129 retransmissões e guardou entre 230 e 281 mensagens
que chegaram adiantadas.

Com 20% de perda e duas rodadas seguidas (50 e 100 mensagens), e com 10% de perda e 1000 mensagens por
peer, o resultado foi o mesmo: nenhuma mensagem perdida, nenhuma violação FIFO e todos os processos
terminando sozinhos. No teste com 1000 mensagens, cada peer fez entre 1135 e 1199 retransmissões e
guardou entre 2457 e 2624 mensagens.
