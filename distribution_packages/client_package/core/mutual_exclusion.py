"""
Exclusão Mútua Distribuída - Algoritmo de Ricart-Agrawala

Implementa exclusão mútua sem coordenador central usando
timestamps de Lamport para ordenação de requisições.

Protocolo:
1. Para entrar em CS: Enviar REQUEST(timestamp) para TODOS os outros processos
2. Ao receber REQUEST de Q:
   - Se não interessado em CS: Enviar OK imediatamente
   - Se já em CS: Adiar OK (enfileirar)
   - Se também querendo CS: Comparar timestamps
     * Se timestamp_Q < timestamp_local → Enviar OK (Q tem prioridade)
     * Se timestamp_Q > timestamp_local → Adiar OK (eu tenho prioridade)
3. Entrar em CS quando recebido OK de TODOS
4. Ao sair de CS: Enviar OK para todas as requisições adiadas

Propriedades:
- Exclusão mútua: Garantida
- Deadlock-free: Sim (ordem total por timestamp)
- Fairness: Sim (FIFO por timestamp)
- Mensagens por entrada em CS: 2(N-1) onde N = número de processos

Referência:
Ricart, G. & Agrawala, A.K. (1981). "An Optimal Algorithm for
Mutual Exclusion in Computer Networks"
"""

import threading
import time
from typing import List, Set, Callable, Dict, Any, Optional
from enum import Enum
from collections import deque
from dataclasses import dataclass


class MutexState(Enum):
    """Estados possíveis do processo em relação ao mutex"""
    RELEASED = "RELEASED"  # Não está interessado em CS
    WANTED = "WANTED"      # Quer entrar em CS (aguardando OKs)
    HELD = "HELD"          # Dentro da CS


@dataclass
class DeferredRequest:
    """Requisição adiada para responder depois"""
    sender_id: str
    request_timestamp: int
    received_at: float  # timestamp físico


class RicartAgrawalaMutex:
    """
    Implementação do algoritmo de Ricart-Agrawala para exclusão mútua distribuída

    Example:
        # Criar mutex para 3 processos
        mutex = RicartAgrawalaMutex(
            process_id="drone-01",
            all_process_ids=["drone-01", "drone-02", "drone-03"],
            lamport_clock=my_lamport_clock,
            message_sender=send_message_func,
            resource_name="landing-pad"
        )

        # Solicitar acesso exclusivo
        mutex.request_cs()
        try:
            # === CRITICAL SECTION ===
            print("Dentro da seção crítica!")
            do_exclusive_work()
        finally:
            # Sempre liberar!
            mutex.release_cs()
    """

    def __init__(self, process_id: str, all_process_ids: List[str],
                 lamport_clock, message_sender: Callable,
                 resource_name: str = "default"):
        """
        Inicializa algoritmo de Ricart-Agrawala

        Args:
            process_id: ID deste processo
            all_process_ids: Lista de IDs de TODOS os processos (incluindo este)
            lamport_clock: Instância de LamportClock para timestamps
            message_sender: Função para enviar mensagens (msg) → None
            resource_name: Nome do recurso protegido (para logging)
        """
        self.process_id = process_id
        self.all_processes = [p for p in all_process_ids if p != process_id]
        self.lamport = lamport_clock
        self.send_message = message_sender
        self.resource_name = resource_name

        # Estado do mutex
        self.state = MutexState.RELEASED
        self.request_timestamp = 0  # Timestamp da nossa requisição atual

        # Controle de OKs recebidos
        self.replies_received: Set[str] = set()

        # Fila de requisições adiadas
        self.deferred_replies: deque = deque()

        # Sincronização de threads
        self.lock = threading.Lock()
        self.condition = threading.Condition(self.lock)

        # Estatísticas
        self.stats = {
            'requests': 0,          # Quantas vezes entramos em CS
            'grants': 0,            # Quantas vezes conseguimos acesso
            'deferrals': 0,         # Quantas requisições adiamos
            'conflicts': 0,         # Quantas vezes competimos com outros
            'ok_sent': 0,           # OKs enviados
            'ok_received': 0        # OKs recebidos
        }

        # Logging
        self.request_log: List[Dict[str, Any]] = []

    def request_cs(self, timeout: float = None) -> bool:
        """
        Solicita acesso à seção crítica (BLOQUEANTE)

        Args:
            timeout: Tempo máximo de espera em segundos (None = infinito)

        Returns:
            True se conseguiu acesso, False se timeout

        Raises:
            RuntimeError: Se já está em WANTED ou HELD

        Note:
            Esta função BLOQUEIA até conseguir acesso de todos!
        """
        with self.lock:
            if self.state != MutexState.RELEASED:
                raise RuntimeError(f"Cannot request CS while in state {self.state}")

            # Muda para WANTED
            self.state = MutexState.WANTED
            self.request_timestamp = self.lamport.send_event(f"REQUEST_CS:{self.resource_name}")
            self.replies_received.clear()
            self.stats['requests'] += 1

            # Log da requisição
            self.request_log.append({
                'timestamp': self.request_timestamp,
                'time': time.time(),
                'resource': self.resource_name,
                'state': 'REQUEST_SENT'
            })

        # Importa aqui para evitar import circular
        import sys
        import os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
        from shared.message_protocol_v2 import MessageFactory, Actions

        # Envia REQUEST para todos os outros processos
        for peer in self.all_processes:
            msg = MessageFactory.create_command(
                sender_id=self.process_id,
                action=Actions.MUTEX_REQUEST,
                payload={
                    'resource': self.resource_name,
                    'request_timestamp': self.request_timestamp
                },
                recipient_id=peer,
                lamport_timestamp=self.request_timestamp
            )
            self.send_message(msg)

        # Aguarda OK de TODOS (ou timeout)
        with self.lock:
            start_time = time.time()
            while len(self.replies_received) < len(self.all_processes):
                if timeout is not None:
                    remaining = timeout - (time.time() - start_time)
                    if remaining <= 0:
                        # Timeout! Cancela requisição
                        self.state = MutexState.RELEASED
                        return False

                    wait_result = self.condition.wait(timeout=remaining)
                    if not wait_result:  # Timeout do wait
                        continue
                else:
                    self.condition.wait()

            # Conseguiu todos os OKs!
            self.state = MutexState.HELD
            self.stats['grants'] += 1

            self.request_log.append({
                'timestamp': self.request_timestamp,
                'time': time.time(),
                'resource': self.resource_name,
                'state': 'ENTERED_CS'
            })

            return True

    def release_cs(self):
        """
        Libera a seção crítica

        Envia OK para todas as requisições que foram adiadas

        Raises:
            RuntimeError: Se não está em HELD
        """
        with self.lock:
            if self.state != MutexState.HELD:
                raise RuntimeError(f"Cannot release CS while in state {self.state}")

            self.state = MutexState.RELEASED

            self.request_log.append({
                'timestamp': self.request_timestamp,
                'time': time.time(),
                'resource': self.resource_name,
                'state': 'RELEASED_CS'
            })

            # Envia OK para todos os requests adiados
            deferred_count = len(self.deferred_replies)
            while self.deferred_replies:
                deferred = self.deferred_replies.popleft()
                self._send_ok(deferred.sender_id, deferred.request_timestamp)

        # Log fora do lock para evitar deadlock
        if deferred_count > 0:
            pass  # Já logado no _send_ok

    def handle_request(self, msg) -> None:
        """
        Processa REQUEST recebido de outro processo

        Args:
            msg: Mensagem do tipo MUTEX_REQUEST

        Algorithm:
            if state == RELEASED:
                send OK
            elif state == HELD:
                defer OK
            elif state == WANTED:
                if their_timestamp < my_timestamp:
                    send OK  # Eles têm prioridade
                elif their_timestamp == my_timestamp and sender_id < process_id:
                    send OK  # Desempate por ID
                else:
                    defer OK  # Nós temos prioridade
        """
        sender = msg.sender_id
        their_timestamp = msg.payload['request_timestamp']

        with self.lock:
            # Atualiza relógio de Lamport
            self.lamport.receive_event(msg.lamport_timestamp, msg.action, sender)

            if self.state == MutexState.RELEASED:
                # Não estamos interessados: OK imediato
                self._send_ok(sender, their_timestamp)

            elif self.state == MutexState.HELD:
                # Já estamos em CS: adiar OK
                self.deferred_replies.append(DeferredRequest(
                    sender_id=sender,
                    request_timestamp=their_timestamp,
                    received_at=time.time()
                ))
                self.stats['deferrals'] += 1

            elif self.state == MutexState.WANTED:
                # Ambos querendo CS: comparar timestamps
                self.stats['conflicts'] += 1

                # Eles têm prioridade se:
                # 1. Timestamp deles é menor OU
                # 2. Timestamps iguais E ID deles é menor (desempate)
                they_have_priority = (
                    their_timestamp < self.request_timestamp or
                    (their_timestamp == self.request_timestamp and sender < self.process_id)
                )

                if they_have_priority:
                    # Eles ganham: OK imediato
                    self._send_ok(sender, their_timestamp)
                else:
                    # Nós ganhamos: adiar OK
                    self.deferred_replies.append(DeferredRequest(
                        sender_id=sender,
                        request_timestamp=their_timestamp,
                        received_at=time.time()
                    ))
                    self.stats['deferrals'] += 1

    def handle_ok(self, msg) -> None:
        """
        Processa OK recebido de outro processo

        Args:
            msg: Mensagem do tipo MUTEX_OK
        """
        sender = msg.sender_id

        with self.lock:
            self.replies_received.add(sender)
            self.stats['ok_received'] += 1

            # Se recebemos todos os OKs, notifica quem está aguardando
            if len(self.replies_received) == len(self.all_processes):
                self.condition.notify()

    def _send_ok(self, recipient: str, request_timestamp: int):
        """
        Envia mensagem OK para um processo

        Args:
            recipient: ID do destinatário
            request_timestamp: Timestamp da requisição dele
        """
        from ..shared.message_protocol_v2 import MessageFactory, Actions

        ok_timestamp = self.lamport.send_event("MUTEX_OK")

        ok_msg = MessageFactory.create_command(
            sender_id=self.process_id,
            action=Actions.MUTEX_OK,
            payload={
                'resource': self.resource_name,
                'request_timestamp': request_timestamp
            },
            recipient_id=recipient,
            lamport_timestamp=ok_timestamp
        )
        self.send_message(ok_msg)
        self.stats['ok_sent'] += 1

    def get_statistics(self) -> Dict[str, Any]:
        """
        Obtém estatísticas do mutex

        Returns:
            Dicionário com métricas de uso
        """
        with self.lock:
            return {
                'process_id': self.process_id,
                'resource': self.resource_name,
                'state': self.state.value,
                'current_timestamp': self.request_timestamp if self.state != MutexState.RELEASED else None,
                'requests': self.stats['requests'],
                'grants': self.stats['grants'],
                'deferrals': self.stats['deferrals'],
                'conflicts': self.stats['conflicts'],
                'ok_sent': self.stats['ok_sent'],
                'ok_received': self.stats['ok_received'],
                'deferred_queue_size': len(self.deferred_replies)
            }

    def get_state(self) -> MutexState:
        """Obtém estado atual do mutex"""
        with self.lock:
            return self.state

    def is_held(self) -> bool:
        """Verifica se está dentro da CS"""
        return self.get_state() == MutexState.HELD

    def get_request_log(self, limit: int = None) -> List[Dict[str, Any]]:
        """Obtém histórico de requisições"""
        with self.lock:
            if limit is None:
                return self.request_log.copy()
            else:
                return self.request_log[-limit:].copy()

    def __str__(self) -> str:
        """Representação em string"""
        state = self.get_state()
        return f"RicartAgrawalaMutex({self.process_id}, resource={self.resource_name}, state={state.value})"

    def __repr__(self) -> str:
        """Representação para debug"""
        stats = self.get_statistics()
        return (f"RicartAgrawalaMutex(process_id='{self.process_id}', "
                f"resource='{self.resource_name}', "
                f"state={stats['state']}, "
                f"requests={stats['requests']})")


# Context Manager para uso com 'with'
class MutexContext:
    """
    Context manager para uso conveniente do mutex

    Example:
        with MutexContext(mutex):
            # === CRITICAL SECTION ===
            print("Acesso exclusivo garantido!")
    """

    def __init__(self, mutex: RicartAgrawalaMutex, timeout: float = None):
        self.mutex = mutex
        self.timeout = timeout
        self.acquired = False

    def __enter__(self):
        self.acquired = self.mutex.request_cs(timeout=self.timeout)
        if not self.acquired:
            raise TimeoutError(f"Failed to acquire mutex for {self.mutex.resource_name}")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.acquired:
            self.mutex.release_cs()
        return False  # Não suprime exceções
