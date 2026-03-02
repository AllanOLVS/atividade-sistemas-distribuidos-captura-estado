# Relatório Técnico - Simulação de Captura de Estado Global com Clocks de Lamport

## 1. Diagrama do Modelo Implementado

```
┌─────────────────┐     TCP/Socket     ┌─────────────────┐
│   Processo P1   │◄──────────────────►│   Processo P2   │
│   (porta 5001)  │                    │   (porta 5002)  │
│                 │                    │                 │
│ - Relógio Lamp. │                    │ - Relógio Lamp. │
│ - Contador      │                    │ - Contador      │
│ - Estado ON/OFF │                    │ - Estado ON/OFF │
└────────┬────────┘                    └────────┬────────┘
         │                                      │
         │            TCP/Socket                │
         │        ┌─────────────────┐           │
         └───────►│   Processo P3   │◄──────────┘
                  │   (porta 5003)  │
                  │                 │
                  │ - Relógio Lamp. │
                  │ - Contador      │
                  │ - Estado ON/OFF │
                  └─────────────────┘
```

Cada processo roda em um terminal separado e se comunica com os demais via sockets TCP. A comunicação é direta (ponto a ponto) entre todos os processos, formando uma topologia de grafo completo.

## 2. Relógio Lógico de Lamport

O relógio de Lamport é um mecanismo para ordenar eventos em sistemas distribuídos onde não há um relógio global compartilhado. As regras são:

1. **Evento interno ou envio de mensagem**: o processo incrementa seu relógio local em 1.
2. **Recebimento de mensagem**: o processo atualiza seu relógio para `max(relógio_local, relógio_recebido) + 1`.

Isso garante a propriedade de **causalidade**: se um evento A acontece antes de B, então o timestamp de A será menor que o de B.

Na implementação, cada mensagem carrega o valor do relógio do remetente no campo `relogio`, e o receptor aplica a regra do `max + 1`.

## 3. Algoritmo de Chandy-Lamport

O algoritmo de Chandy-Lamport permite capturar um **estado global consistente** de um sistema distribuído sem pausar os processos. O funcionamento é:

1. **Iniciação**: Um processo (o iniciador) salva seu estado local e envia uma mensagem especial chamada **MARKER** por todos os seus canais de saída.

2. **Ao receber um MARKER pela primeira vez**: O processo que recebe salva seu próprio estado local, marca o canal do remetente como vazio, começa a gravar as mensagens recebidas nos demais canais e propaga o MARKER para todos os seus vizinhos.

3. **Ao receber um MARKER em canal já gravando**: O processo para de gravar o canal correspondente. As mensagens gravadas até então representam as **mensagens em trânsito** naquele canal.

4. **Conclusão**: Quando todos os canais de um processo receberam o MARKER, o snapshot local está completo. Os estados locais e mensagens em trânsito de todos os processos formam o estado global.

Na implementação, após cada processo completar seu snapshot local, ele envia seu estado de volta ao processo iniciador via mensagem `ESTADO_SNAPSHOT`, que então gera o relatório final consolidado.

## 4. Captura de Estado na Implementação

A captura funciona da seguinte maneira no código:

1. O usuário pressiona `s` + ENTER em um dos terminais para iniciar o snapshot.
2. O processo iniciador:
   - Salva seu estado (contador, estado ON/OFF, relógio)
   - Envia mensagens MARKER para P2 e P3
   - Começa a gravar mensagens recebidas em todos os canais
3. Ao receber o MARKER, P2 e P3:
   - Salvam seus estados locais
   - Propagam o MARKER
   - Gravam mensagens que chegam antes do segundo MARKER
4. Quando cada processo recebe MARKERs de todos os canais, seu snapshot local é concluído.
5. P2 e P3 enviam seus estados de volta ao iniciador.
6. O iniciador gera o **relatório final** com o estado de todos os processos e as mensagens em trânsito.

O relatório é exibido no terminal e salvo em arquivo `relatorio_snapshot_PX.txt`.

## 5. Eventos Gerados

A simulação gera três tipos de eventos:

| Tipo de Evento | Descrição | Efeito no Relógio |
|---|---|---|
| **Evento Interno** | Muda o estado local sem comunicação | `relógio += 1` |
| **Envio de Mensagem** | Envia dados para outro processo | `relógio += 1` |
| **Recebimento de Mensagem** | Recebe dados de outro processo | `max(local, recebido) + 1` |

## 6. Capturas de Logs

Ao executar a simulação, os logs serão gerados tanto no terminal quanto nos arquivos `log_processo_1.txt`, `log_processo_2.txt` e `log_processo_3.txt`.

Exemplo de saída esperada no terminal:

```
[P1 | Relógio: 1] Evento INTERNO. Contador: 1, Estado: ON
[P1 | Relógio: 2] Evento de ENVIO para P2. Contador: 2, Estado: ON
[P1 | Relógio: 5] Recebeu mensagem de P3. Dados: Dado_42
[P1 | Relógio: 6] INICIANDO PROTOCOLO DE SNAPSHOT (Chandy-Lamport)
[P1 | Relógio: 6] --- ESTADO LOCAL CAPTURADO: Contador=3, Estado=ON ---

============================================================
       RELATÓRIO FINAL - ESTADO GLOBAL CAPTURADO
============================================================

Protocolo utilizado: Chandy-Lamport
Snapshot iniciado pelo Processo P1

------------------------------------------------------------
ESTADO DE CADA PROCESSO:
------------------------------------------------------------
  Processo P1:
    Contador Local: 3
    Estado: ON
    Relógio de Lamport: 6

  Processo P2:
    Contador Local: 5
    Estado: OFF
    Relógio de Lamport: 8

  Processo P3:
    Contador Local: 2
    Estado: ON
    Relógio de Lamport: 7

------------------------------------------------------------
MENSAGENS EM TRÂNSITO:
------------------------------------------------------------
  Canal P2 -> P1: dados=Dado_55, relógio=7

============================================================
       FIM DO RELATÓRIO
============================================================
```
