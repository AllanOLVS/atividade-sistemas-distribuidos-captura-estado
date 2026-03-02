import socket
import threading
import json
import time
import sys
import random
import os

# Configuração fixa para os 3 processos 
PROCESSOS = {
    1: ('127.0.0.1', 9001),
    2: ('127.0.0.1', 9002),
    3: ('127.0.0.1', 9003)
}

class ProcessoDistribuido:
    def __init__(self, pid):
        self.pid = pid
        self.host, self.port = PROCESSOS[pid]
        self.peers = {k: v for k, v in PROCESSOS.items() if k != pid}
        
        # Estado Local e Relógio de Lamport
        self.relogio = 0
        self.contador_local = 0       # Variável simples de estado (contador)
        self.estado = "ON"            # Variável de estado ON/OFF
        self.lock = threading.Lock()
        
        # Variáveis do Algoritmo de Chandy-Lamport
        self.gravando_estado = False
        self.estado_salvo = None
        self.estado_salvo_onoff = None
        self.relogio_salvo = None
        self.canais_gravando = {p: False for p in self.peers}
        self.mensagens_em_transito = {p: [] for p in self.peers}
        self.canais_fechados = {p: False for p in self.peers}
        
        # Controle do relatório global (usado pelo iniciador)
        self.iniciador_snapshot = False
        self.estados_recebidos = {}
        self.total_peers = len(self.peers)
        
        # Log em arquivo
        self.log_file = open(f"log_processo_{self.pid}.txt", "w", encoding="utf-8")
        
        # Configuração do Socket Servidor TCP
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((self.host, self.port))
        self.server.listen(5)
        
    def log(self, mensagem):
        """Registra no terminal e em arquivo os eventos e timestamps"""
        linha = f"[P{self.pid} | Relógio: {self.relogio}] {mensagem}"
        print(linha)
        self.log_file.write(linha + "\n")
        self.log_file.flush()

    def enviar_mensagem(self, destino, tipo_msg, dados=None):
        """Envia mensagem via socket TCP para um processo destino"""
        msg = {
            "tipo": tipo_msg,
            "remetente": self.pid,
            "relogio": self.relogio,
            "dados": dados
        }
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.connect(PROCESSOS[destino])
            s.sendall(json.dumps(msg).encode('utf-8'))
            s.close()
        except ConnectionRefusedError:
            pass  # O processo destino ainda não foi iniciado

    def evento_interno(self):
        """Evento interno: atualiza relógio e estado sem enviar mensagem"""
        with self.lock:
            self.relogio += 1
            self.contador_local += 1
            # Alterna o estado ON/OFF aleatoriamente
            if random.random() < 0.3:
                self.estado = "OFF" if self.estado == "ON" else "ON"
            self.log(f"Evento INTERNO. Contador: {self.contador_local}, Estado: {self.estado}")

    def evento_envio(self, destino, dados):
        """Evento de envio: atualiza relógio, estado e envia mensagem"""
        with self.lock:
            self.relogio += 1
            self.contador_local += 1
            self.log(f"Evento de ENVIO para P{destino}. Contador: {self.contador_local}, Estado: {self.estado}")
            self.enviar_mensagem(destino, "APP", dados)

    def processar_mensagem(self, msg):
        """Processa a mensagem recebida e aplica a lógica de Lamport e Chandy-Lamport"""
        remetente = msg["remetente"]
        relogio_recebido = msg["relogio"]
        tipo = msg["tipo"]

        with self.lock:
            # Atualização do Relógio de Lamport no recebimento
            self.relogio = max(self.relogio, relogio_recebido) + 1
            
            if tipo == "MARKER":
                self.log(f"Recebeu MARKER de P{remetente}")
                if not self.gravando_estado:
                    # Inicia a gravação do estado por receber o primeiro MARKER
                    self.gravando_estado = True
                    self.estado_salvo = self.contador_local
                    self.estado_salvo_onoff = self.estado
                    self.relogio_salvo = self.relogio
                    self.log(f"--- ESTADO LOCAL CAPTURADO: Contador={self.estado_salvo}, Estado={self.estado_salvo_onoff} ---")
                    
                    # Marca o canal que enviou o marker como vazio (fechado)
                    self.canais_fechados[remetente] = True
                    
                    # Começa a gravar mensagens nos outros canais e propaga o MARKER
                    for peer in self.peers:
                        if peer != remetente:
                            self.canais_gravando[peer] = True
                        self.enviar_mensagem(peer, "MARKER")
                else:
                    # Já estava gravando, então fecha o canal do remetente
                    self.canais_gravando[remetente] = False
                    self.canais_fechados[remetente] = True
                
                self.verificar_fim_snapshot()

            elif tipo == "APP":
                self.log(f"Recebeu mensagem de P{remetente}. Dados: {msg['dados']}")
                self.contador_local += 1  # Processa a aplicação
                
                # Se está gravando este canal, salva a mensagem como "em trânsito"
                if self.canais_gravando.get(remetente, False):
                    self.mensagens_em_transito[remetente].append(msg)
                    self.log(f"Mensagem em trânsito capturada do canal P{remetente}")

            elif tipo == "ESTADO_SNAPSHOT":
                # Recebe o estado de outro processo (no iniciador do snapshot)
                dados_estado = msg["dados"]
                self.estados_recebidos[remetente] = dados_estado
                self.log(f"Recebeu estado do snapshot de P{remetente}")
                self.verificar_relatorio_global()

    def verificar_fim_snapshot(self):
        """Verifica se todos os canais já receberam o Marker e encerra o Snapshot"""
        if all(self.canais_fechados.values()):
            self.log("Snapshot local concluído.")
            
            # Exibe no terminal
            print("\n" + "=" * 50)
            print(f"SNAPSHOT CONCLUÍDO EM P{self.pid}")
            print(f"  Estado Local - Contador: {self.estado_salvo}, Estado: {self.estado_salvo_onoff}")
            print(f"  Relógio de Lamport: {self.relogio_salvo}")
            print(f"  Mensagens em Trânsito Capturadas:")
            for p, msgs in self.mensagens_em_transito.items():
                if msgs:
                    for m in msgs:
                        print(f"    -> De P{m['remetente']}: dados={m['dados']}, relógio={m['relogio']}")
                else:
                    print(f"    -> De P{p}: nenhuma")
            print("=" * 50 + "\n")

            # Salva no arquivo de log
            self.log_file.write("\n" + "=" * 50 + "\n")
            self.log_file.write(f"SNAPSHOT CONCLUÍDO EM P{self.pid}\n")
            self.log_file.write(f"  Estado Local - Contador: {self.estado_salvo}, Estado: {self.estado_salvo_onoff}\n")
            self.log_file.write(f"  Relógio de Lamport: {self.relogio_salvo}\n")
            self.log_file.write(f"  Mensagens em Trânsito:\n")
            for p, msgs in self.mensagens_em_transito.items():
                if msgs:
                    for m in msgs:
                        self.log_file.write(f"    -> De P{m['remetente']}: dados={m['dados']}, relógio={m['relogio']}\n")
                else:
                    self.log_file.write(f"    -> De P{p}: nenhuma\n")
            self.log_file.write("=" * 50 + "\n\n")
            self.log_file.flush()

            # Se não é o iniciador, envia o estado de volta pro iniciador
            if not self.iniciador_snapshot:
                # Tenta enviar para todos os peers (o iniciador receberá)
                estado_info = {
                    "pid": self.pid,
                    "contador": self.estado_salvo,
                    "estado_onoff": self.estado_salvo_onoff,
                    "relogio": self.relogio_salvo,
                    "mensagens_em_transito": {
                        str(p): [{"remetente": m["remetente"], "dados": m["dados"], "relogio": m["relogio"]} for m in msgs]
                        for p, msgs in self.mensagens_em_transito.items()
                    }
                }
                for peer in self.peers:
                    self.enviar_mensagem(peer, "ESTADO_SNAPSHOT", estado_info)
            else:
                # É o iniciador — armazena o próprio estado e verifica se pode gerar o relatório
                self.estados_recebidos[self.pid] = {
                    "pid": self.pid,
                    "contador": self.estado_salvo,
                    "estado_onoff": self.estado_salvo_onoff,
                    "relogio": self.relogio_salvo,
                    "mensagens_em_transito": {
                        str(p): [{"remetente": m["remetente"], "dados": m["dados"], "relogio": m["relogio"]} for m in msgs]
                        for p, msgs in self.mensagens_em_transito.items()
                    }
                }
                self.verificar_relatorio_global()
            
            # Reseta para permitir novos snapshots futuros
            self.gravando_estado = False
            self.canais_gravando = {p: False for p in self.peers}
            self.mensagens_em_transito = {p: [] for p in self.peers}
            self.canais_fechados = {p: False for p in self.peers}

    def verificar_relatorio_global(self):
        """Verifica se recebeu todos os estados e gera o relatório global"""
        if len(self.estados_recebidos) == len(PROCESSOS):
            self.gerar_relatorio_global()

    def gerar_relatorio_global(self):
        """Gera um relatório final consolidado do estado global capturado"""
        separador = "=" * 60
        relatorio = []
        relatorio.append("")
        relatorio.append(separador)
        relatorio.append("       RELATÓRIO FINAL - ESTADO GLOBAL CAPTURADO")
        relatorio.append(separador)
        relatorio.append("")
        relatorio.append("Protocolo utilizado: Chandy-Lamport")
        relatorio.append(f"Snapshot iniciado pelo Processo P{self.pid}")
        relatorio.append("")
        relatorio.append("-" * 60)
        relatorio.append("ESTADO DE CADA PROCESSO:")
        relatorio.append("-" * 60)

        for pid in sorted(self.estados_recebidos.keys()):
            estado = self.estados_recebidos[pid]
            relatorio.append(f"  Processo P{estado['pid']}:")
            relatorio.append(f"    Contador Local: {estado['contador']}")
            relatorio.append(f"    Estado: {estado['estado_onoff']}")
            relatorio.append(f"    Relógio de Lamport: {estado['relogio']}")
            relatorio.append("")

        relatorio.append("-" * 60)
        relatorio.append("MENSAGENS EM TRÂNSITO:")
        relatorio.append("-" * 60)

        tem_msg_transito = False
        for pid in sorted(self.estados_recebidos.keys()):
            estado = self.estados_recebidos[pid]
            msgs_transito = estado.get("mensagens_em_transito", {})
            for canal, msgs in msgs_transito.items():
                if msgs:
                    tem_msg_transito = True
                    for m in msgs:
                        relatorio.append(f"  Canal P{m['remetente']} -> P{estado['pid']}: dados={m['dados']}, relógio={m['relogio']}")

        if not tem_msg_transito:
            relatorio.append("  Nenhuma mensagem em trânsito no momento da captura.")

        relatorio.append("")
        relatorio.append(separador)
        relatorio.append("       FIM DO RELATÓRIO")
        relatorio.append(separador)
        relatorio.append("")

        texto = "\n".join(relatorio)
        
        # Exibe no terminal
        print(texto)

        # Salva no arquivo de log
        self.log_file.write(texto + "\n")
        self.log_file.flush()

        # Salva em arquivo separado
        with open(f"relatorio_snapshot_P{self.pid}.txt", "w", encoding="utf-8") as f:
            f.write(texto)
        
        self.log(f"Relatório global salvo em relatorio_snapshot_P{self.pid}.txt")

        # Reseta para futuros snapshots
        self.iniciador_snapshot = False
        self.estados_recebidos = {}

    def iniciar_snapshot(self):
        """Gatilho para iniciar o protocolo de captura de estado global"""
        with self.lock:
            self.log("INICIANDO PROTOCOLO DE SNAPSHOT (Chandy-Lamport)")
            self.gravando_estado = True
            self.iniciador_snapshot = True
            self.estados_recebidos = {}
            self.estado_salvo = self.contador_local
            self.estado_salvo_onoff = self.estado
            self.relogio_salvo = self.relogio
            self.log(f"--- ESTADO LOCAL CAPTURADO: Contador={self.estado_salvo}, Estado={self.estado_salvo_onoff} ---")
            
            for peer in self.peers:
                self.canais_gravando[peer] = True
                self.enviar_mensagem(peer, "MARKER")

    def escutar_conexoes(self):
        """Thread para escutar mensagens recebidas"""
        while True:
            conn, addr = self.server.accept()
            data = conn.recv(4096)
            if data:
                msg = json.loads(data.decode('utf-8'))
                self.processar_mensagem(msg)
            conn.close()

    def simular_atividade(self):
        """Thread para simular o comportamento da aplicação (eventos internos e envio periódico)"""
        while True:
            time.sleep(random.uniform(2, 5))
            
            # Alterna entre evento interno e evento de envio
            if random.random() < 0.4:
                self.evento_interno()
            else:
                destino_aleatorio = random.choice(list(self.peers.keys()))
                self.evento_envio(destino_aleatorio, f"Dado_{random.randint(1,100)}")

    def iniciar(self):
        # Inicia a thread do servidor TCP
        threading.Thread(target=self.escutar_conexoes, daemon=True).start()
        # Inicia a thread de atividade da aplicação
        threading.Thread(target=self.simular_atividade, daemon=True).start()
        
        self.log(f"Processo {self.pid} iniciado na porta {self.port}.")
        
        # Interface de comando no terminal
        while True:
            cmd = input()
            if cmd.lower() == 's':
                self.iniciar_snapshot()

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Uso: python simulacao.py <id_do_processo (1, 2 ou 3)>")
        sys.exit(1)
        
    pid = int(sys.argv[1])
    if pid not in PROCESSOS:
        print("ID inválido. Use 1, 2 ou 3.")
        sys.exit(1)
        
    processo = ProcessoDistribuido(pid)
    print("--------------------------------------------------")
    print(f"Processo {pid} rodando. Pressione 's' + ENTER para iniciar um Snapshot.")
    print("--------------------------------------------------")
    processo.iniciar()