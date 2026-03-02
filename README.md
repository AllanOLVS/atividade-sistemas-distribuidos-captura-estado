# Simulação de Captura de Estado Global com Clocks de Lamport

Simulação distribuída com 3 processos que se comunicam via sockets TCP, utilizando relógios lógicos de Lamport e o algoritmo de Chandy-Lamport para captura de estado global.

## Requisitos

- Python 3.x

## Como Executar

Abra 3 terminais separados e execute em cada um:

```bash
# Terminal 1
python simulacao.py 1

# Terminal 2
python simulacao.py 2

# Terminal 3
python simulacao.py 3
```

Os processos começam a trocar mensagens automaticamente.

## Iniciar a Captura de Estado Global (Snapshot)

Em qualquer terminal, digite `s` e pressione ENTER para iniciar o protocolo de Chandy-Lamport.

O relatório do estado global será exibido no terminal do processo que iniciou o snapshot e salvo no arquivo `relatorio_snapshot_PX.txt`.

## Arquivos Gerados

- `log_processo_X.txt` — log de eventos e timestamps de cada processo
- `relatorio_snapshot_PX.txt` — relatório do estado global capturado
