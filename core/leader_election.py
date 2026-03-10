"""
Eleição de Líder Distribuída - Algoritmo Bully

Implementa eleição de líder sem coordenador fixo, onde o processo
com maior ID sempre se torna o líder.

Protocolo:
1. Processo P detecta falha do líder
2. P envia ELECTION para todos os processos com ID > P
3. Se P recebe OK de alguém:
   - P espera por mensagem COORDINATOR
   - Se timeout → recomeça eleição
4. Se P não recebe nenhum OK:
   - P se torna o líder
   - P envia COORDINATOR para todos com ID < P
5. Líder envia HEARTBEAT periodicamente
6. Processos detectam falha por timeout de heartbeat

Propriedades:
- Sempre converge para um líder único
- Maior ID vivo sempre vence (bully)
- Tolera falhas durante eleição
- Número de mensagens: O(N²) no pior caso

Referência:
Garcia-Molina, H. (1982). "Elections in a Distributed Computing System"
"""

import threading
import time
from typing import List, Set, Callable, Dict, Any, Optional
from enum import Enum
from dataclasses import dataclass
from collections import deque


class ElectionState(Enum):
    """Estados possíveis do processo em relação à eleição"""
    FOLLOWER = "FOLLOWER"        # Não é líder
    CANDIDATE = "CANDIDATE"      # Participando de eleição
    LEADER = "LEADER"            # É o líder atual


@dataclass
class ElectionRecord:
    """Registro de evento de eleição"""
    timestamp: float
    event_type: str
    process_id: str
    details: str


class BullyElection:
    """
    Implementação do algoritmo Bully para eleição de líder distribuída

    Example:
        # Criar eleição para 3 processos
        election = BullyElection(
            process_id="drone-02",
            all_process_ids=["drone-01", "drone-02", "drone-03"],
            message_sender=send_message_func,
            group_name="drone-fleet"
        )

        # Detectar falha do líder e iniciar eleição
        election.start_election("leader_timeout")

        # Verificar se é líder
        if election.is_leader():
            coordinate_tasks()

        # Processar mensagens recebidas
        election.handle_election(msg)
        election.handle_ok(msg)
        election.handle_coordinator(msg)
    """

    def __init__(self, process_id: str, all_process_ids: List[str],
                 message_sender: Callable,
                 group_name: str = "default",
                 heartbeat_interval: float = 3.0,
                 election_timeout: float = 5.0):
        """
        Inicializa algoritmo Bully

        Args:
            process_id: ID deste processo
            all_process_ids: Lista de IDs de TODOS os processos
            message_sender: Função para enviar mensagens (msg) → None
            group_name: Nome do grupo (para múltiplos grupos de eleição)
            heartbeat_interval: Intervalo entre heartbeats do líder (segundos)
            election_timeout: Timeout para aguardar COORDINATOR (segundos)
        """
        self.process_id = process_id
        self.all_processes = sorted(all_process_ids)  # Ordem consistente
        self.send_message = message_sender
        self.group_name = group_name
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout

        if process_id not in self.all_processes:
            raise ValueError(f"process_id '{process_id}' must be in all_process_ids")

        # Estado da eleição
        self.state = ElectionState.FOLLOWER
        self.current_leader: Optional[str] = None
        self.last_heartbeat_time: float = time.time()

        # Controle de eleição
        self.election_in_progress = False
        self.received_ok = False
        self.election_start_time: float = 0

        # Processos com ID maior que o nosso (podem virar líderes)
        self.higher_processes = [p for p in self.all_processes if p > process_id]

        # Processos com ID menor que o nosso (receberão COORDINATOR de nós)
        self.lower_processes = [p for p in self.all_processes if p < process_id]

        # Sincronização
        self.lock = threading.Lock()
        self.coordinator_received = threading.Event()

        # Heartbeat thread (se for líder)
        self.heartbeat_thread: Optional[threading.Thread] = None
        self.heartbeat_running = False

        # Timeout monitoring thread
        self.monitor_thread: Optional[threading.Thread] = None
        self.monitor_running = True
        self.monitor_thread = threading.Thread(target=self._monitor_leader, daemon=True)
        self.monitor_thread.start()

        # Estatísticas
        self.stats = {
            'elections_started': 0,
            'elections_won': 0,
            'times_became_leader': 0,
            'election_messages_sent': 0,
            'ok_messages_sent': 0,
            'coordinator_messages_sent': 0,
            'heartbeats_sent': 0
        }

        # Log de eventos
        self.event_log: deque = deque(maxlen=100)

    def start_election(self, reason: str = "unknown") -> None:
        """
        Inicia processo de eleição

        Args:
            reason: Motivo da eleição (para logging)

        Algorithm:
            1. Se já há eleição em andamento, ignora
            2. Muda estado para CANDIDATE
            3. Envia ELECTION para todos os processos com ID > self
            4. Se ninguém com ID maior:
                - Torna-se líder imediatamente
            5. Caso contrário:
                - Aguarda OK ou timeout
                - Se timeout → vira líder
                - Se OK → aguarda COORDINATOR
        """
        with self.lock:
            if self.election_in_progress:
                return  # Já há eleição em andamento

            self.election_in_progress = True
            self.received_ok = False
            self.election_start_time = time.time()
            self.coordinator_received.clear()
            self.stats['elections_started'] += 1

            self._log_event("ELECTION_STARTED", f"Reason: {reason}")

            # Se não há processos com ID maior, já somos o líder!
            if not self.higher_processes:
                self._become_leader("no_higher_processes")
                return

            # Muda para CANDIDATE
            self.state = ElectionState.CANDIDATE

        # Importa aqui para evitar import circular
        import sys
        import os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
        from shared.message_protocol_v2 import MessageFactory, Actions

        # Envia ELECTION para todos os processos com ID maior
        for peer in self.higher_processes:
            msg = MessageFactory.create_command(
                sender_id=self.process_id,
                action=Actions.ELECTION,
                payload={
                    'group': self.group_name,
                    'reason': reason
                },
                recipient_id=peer
            )
            self.send_message(msg)
            self.stats['election_messages_sent'] += 1

        # Inicia thread para aguardar resposta
        timeout_thread = threading.Thread(
            target=self._wait_for_coordinator,
            daemon=True
        )
        timeout_thread.start()

    def handle_election(self, msg) -> None:
        """
        Processa mensagem ELECTION recebida de outro processo

        Args:
            msg: Mensagem do tipo ELECTION

        Algorithm:
            1. Responde com OK para o remetente
            2. Se ainda não iniciou eleição, inicia uma
        """
        sender = msg.sender_id

        with self.lock:
            self._log_event("ELECTION_RECEIVED", f"From {sender}")

        # Importa aqui para evitar import circular
        import sys
        import os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
        from shared.message_protocol_v2 import MessageFactory, Actions

        # Sempre responde OK (estamos vivos e temos ID maior)
        ok_msg = MessageFactory.create_command(
            sender_id=self.process_id,
            action=Actions.ELECTION_OK,
            payload={
                'group': self.group_name
            },
            recipient_id=sender
        )
        self.send_message(ok_msg)
        self.stats['ok_messages_sent'] += 1

        # Inicia nossa própria eleição (se ainda não iniciamos)
        if not self.election_in_progress:
            self.start_election("received_election_from_lower")

    def handle_ok(self, msg) -> None:
        """
        Processa mensagem OK recebida

        Args:
            msg: Mensagem do tipo ELECTION_OK

        Significa que há alguém com ID maior vivo.
        Aguardamos COORDINATOR dele.
        """
        sender = msg.sender_id

        with self.lock:
            self.received_ok = True
            self._log_event("OK_RECEIVED", f"From {sender}")

    def handle_coordinator(self, msg) -> None:
        """
        Processa mensagem COORDINATOR (anúncio de novo líder)

        Args:
            msg: Mensagem do tipo COORDINATOR

        Atualiza líder atual e reseta timers.
        """
        new_leader = msg.sender_id

        with self.lock:
            self.current_leader = new_leader
            self.last_heartbeat_time = time.time()
            self.state = ElectionState.FOLLOWER
            self.election_in_progress = False
            self.coordinator_received.set()

            self._log_event("NEW_LEADER", f"Leader is now {new_leader}")

    def handle_heartbeat(self, msg) -> None:
        """
        Processa mensagem LEADER_HEARTBEAT

        Args:
            msg: Mensagem do tipo LEADER_HEARTBEAT

        Atualiza timestamp do último heartbeat.
        """
        sender = msg.sender_id

        with self.lock:
            if sender == self.current_leader:
                self.last_heartbeat_time = time.time()

    def _wait_for_coordinator(self):
        """
        Thread que aguarda COORDINATOR ou timeout

        Se timeout → torna-se líder
        Se OK recebido → aguarda COORDINATOR
        """
        time.sleep(self.election_timeout)

        self.lock.acquire()
        try:
            if not self.election_in_progress:
                return  # Eleição já terminou

            # Se recebemos OK, continua aguardando COORDINATOR
            if self.received_ok:
                # Aguarda mais um pouco por COORDINATOR
                coordinator_timeout = self.election_timeout
                self.lock.release()

                # Aguarda COORDINATOR
                received = self.coordinator_received.wait(timeout=coordinator_timeout)

                self.lock.acquire()
                if not received:
                    # Timeout aguardando COORDINATOR, recomeça eleição
                    self._log_event("COORDINATOR_TIMEOUT", "Restarting election")
                    self.lock.release()
                    self.start_election("coordinator_timeout")
                    return
                self.lock.release()
            else:
                # Não recebemos OK de ninguém → somos o líder!
                self._become_leader("election_timeout_no_ok")
                self.lock.release()
        finally:
            # Garante que o lock é liberado se ainda estiver adquirido
            try:
                self.lock.release()
            except:
                pass

    def _become_leader(self, reason: str):
        """
        Processo torna-se o líder

        Args:
            reason: Motivo (para logging)

        1. Muda estado para LEADER
        2. Envia COORDINATOR para todos os processos com ID menor
        3. Inicia thread de heartbeat
        """
        self.state = ElectionState.LEADER
        self.current_leader = self.process_id
        self.election_in_progress = False
        self.stats['elections_won'] += 1
        self.stats['times_became_leader'] += 1

        self._log_event("BECAME_LEADER", f"Reason: {reason}")

        # Importa aqui para evitar import circular
        import sys
        import os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
        from shared.message_protocol_v2 import MessageFactory, Events

        # Anuncia liderança para processos com ID menor
        for peer in self.lower_processes:
            coordinator_msg = MessageFactory.create_event(
                sender_id=self.process_id,
                action=Events.COORDINATOR,
                payload={
                    'group': self.group_name,
                    'reason': reason
                }
            )
            self.send_message(coordinator_msg)
            self.stats['coordinator_messages_sent'] += 1

        # Anuncia para processos com ID maior também (para garantia)
        for peer in self.higher_processes:
            coordinator_msg = MessageFactory.create_event(
                sender_id=self.process_id,
                action=Events.COORDINATOR,
                payload={
                    'group': self.group_name,
                    'reason': reason
                }
            )
            self.send_message(coordinator_msg)
            self.stats['coordinator_messages_sent'] += 1

        # Inicia heartbeat thread
        self._start_heartbeat()

    def _start_heartbeat(self):
        """Inicia thread de heartbeat (apenas se líder)"""
        if self.heartbeat_running:
            return  # Já está rodando

        self.heartbeat_running = True
        self.heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        self.heartbeat_thread.start()

    def _heartbeat_loop(self):
        """Loop de heartbeat (roda apenas quando é líder)"""
        import sys
        import os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
        from shared.message_protocol_v2 import MessageFactory, Events

        while self.heartbeat_running:
            with self.lock:
                if self.state != ElectionState.LEADER:
                    self.heartbeat_running = False
                    break

            # Envia heartbeat para todos
            for peer in self.all_processes:
                if peer != self.process_id:
                    heartbeat_msg = MessageFactory.create_event(
                        sender_id=self.process_id,
                        action=Events.LEADER_HEARTBEAT,
                        payload={
                            'group': self.group_name
                        }
                    )
                    self.send_message(heartbeat_msg)

            self.stats['heartbeats_sent'] += 1

            time.sleep(self.heartbeat_interval)

    def _monitor_leader(self):
        """
        Thread que monitora heartbeats do líder

        Se timeout → inicia eleição
        """
        while self.monitor_running:
            time.sleep(1)  # Verifica a cada 1 segundo

            with self.lock:
                if self.state == ElectionState.LEADER:
                    continue  # Nós somos o líder, não precisa monitorar

                if self.current_leader is None:
                    continue  # Ainda não há líder

                # Verifica timeout do heartbeat
                time_since_heartbeat = time.time() - self.last_heartbeat_time
                timeout_threshold = self.heartbeat_interval * 3  # 3x o intervalo

                if time_since_heartbeat > timeout_threshold:
                    # Líder provavelmente falhou
                    self._log_event("LEADER_TIMEOUT",
                                   f"No heartbeat from {self.current_leader} for {time_since_heartbeat:.1f}s")
                    self.current_leader = None
                    self.lock.release()
                    self.start_election("leader_timeout")
                    self.lock.acquire()

    def _log_event(self, event_type: str, details: str):
        """Registra evento no log (deve ser chamado dentro do lock)"""
        event = ElectionRecord(
            timestamp=time.time(),
            event_type=event_type,
            process_id=self.process_id,
            details=details
        )
        self.event_log.append(event)

    def is_leader(self) -> bool:
        """Verifica se este processo é o líder"""
        with self.lock:
            return self.state == ElectionState.LEADER

    def get_leader(self) -> Optional[str]:
        """Obtém ID do líder atual (None se não há líder)"""
        with self.lock:
            return self.current_leader

    def get_state(self) -> ElectionState:
        """Obtém estado atual"""
        with self.lock:
            return self.state

    def get_statistics(self) -> Dict[str, Any]:
        """
        Obtém estatísticas da eleição

        Returns:
            Dicionário com métricas
        """
        with self.lock:
            return {
                'process_id': self.process_id,
                'group': self.group_name,
                'state': self.state.value,
                'current_leader': self.current_leader,
                'is_leader': self.state == ElectionState.LEADER,
                'elections_started': self.stats['elections_started'],
                'elections_won': self.stats['elections_won'],
                'times_became_leader': self.stats['times_became_leader'],
                'election_messages_sent': self.stats['election_messages_sent'],
                'ok_messages_sent': self.stats['ok_messages_sent'],
                'coordinator_messages_sent': self.stats['coordinator_messages_sent'],
                'heartbeats_sent': self.stats['heartbeats_sent'],
                'time_since_last_heartbeat': time.time() - self.last_heartbeat_time
            }

    def get_event_log(self, limit: int = None) -> List[ElectionRecord]:
        """
        Obtém log de eventos

        Args:
            limit: Número máximo de eventos (None = todos)

        Returns:
            Lista de eventos
        """
        with self.lock:
            if limit is None:
                return list(self.event_log)
            else:
                return list(self.event_log)[-limit:]

    def shutdown(self):
        """Para threads de monitoramento e heartbeat"""
        self.monitor_running = False
        self.heartbeat_running = False

        if self.monitor_thread:
            self.monitor_thread.join(timeout=2)

        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=2)

    def __str__(self) -> str:
        """Representação em string"""
        state = self.get_state()
        leader = self.get_leader()
        return f"BullyElection({self.process_id}, group={self.group_name}, state={state.value}, leader={leader})"

    def __repr__(self) -> str:
        """Representação para debug"""
        stats = self.get_statistics()
        return (f"BullyElection(process_id='{self.process_id}', "
                f"group='{self.group_name}', "
                f"state={stats['state']}, "
                f"leader={stats['current_leader']})")


# Context Manager para garantir shutdown
class ElectionContext:
    """
    Context manager para uso conveniente da eleição

    Example:
        with ElectionContext(election):
            # Usa eleição
            pass
        # Garante shutdown ao sair
    """

    def __init__(self, election: BullyElection):
        self.election = election

    def __enter__(self):
        return self.election

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.election.shutdown()
        return False  # Não suprime exceções
