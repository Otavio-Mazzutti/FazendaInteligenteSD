"""
Relógio Lógico de Lamport

Implementa o algoritmo de Lamport para ordenação causal de eventos
em sistemas distribuídos.

Regras:
1. Evento interno: L = L + 1
2. Envio de mensagem: L = L + 1, anexar L à mensagem
3. Recebimento de mensagem: L = max(L, L_msg) + 1

Referência:
Lamport, L. (1978). "Time, Clocks, and the Ordering of Events
in a Distributed System"
"""

import threading
from typing import List, Dict, Any
from dataclasses import dataclass
from datetime import datetime


@dataclass
class LamportEvent:
    """Registro de um evento para debug e análise"""
    process_id: str
    event_type: str
    clock_value: int
    timestamp: str
    details: str = ""
    received_clock: int = None


class LamportClock:
    """
    Implementação do Relógio Lógico de Lamport

    Propriedades:
    - Monotonicamente crescente
    - Se evento A → evento B, então L(A) < L(B)
    - ATENÇÃO: L(A) < L(B) NÃO implica A → B (pode ser concorrente)

    Exemplo de uso:
        clock = LamportClock("process-01")

        # Evento interno
        clock.tick("start_processing")

        # Envio de mensagem
        timestamp = clock.send_event("SEND_REQUEST")
        msg = create_message(..., lamport_timestamp=timestamp)

        # Recebimento de mensagem
        clock.receive_event(msg.lamport_timestamp, "RECV_REQUEST")
    """

    def __init__(self, process_id: str):
        """
        Inicializa o relógio de Lamport

        Args:
            process_id: Identificador único do processo
        """
        self.process_id = process_id
        self._clock = 0
        self._lock = threading.Lock()
        self._event_log: List[LamportEvent] = []
        self._total_ticks = 0
        self._total_sends = 0
        self._total_receives = 0

    def tick(self, event_type: str = "internal", details: str = "") -> int:
        """
        Incrementa o relógio para evento interno

        Args:
            event_type: Tipo do evento (para logging)
            details: Detalhes adicionais do evento

        Returns:
            Novo valor do relógio

        Example:
            >>> clock = LamportClock("p1")
            >>> clock.tick("process_data")
            1
            >>> clock.tick("compute_result")
            2
        """
        with self._lock:
            self._clock += 1
            self._total_ticks += 1

            event = LamportEvent(
                process_id=self.process_id,
                event_type=event_type,
                clock_value=self._clock,
                timestamp=datetime.now().isoformat(),
                details=details
            )
            self._event_log.append(event)

            return self._clock

    def send_event(self, action: str, details: str = "") -> int:
        """
        Incrementa relógio para envio de mensagem

        Args:
            action: Nome da ação/mensagem sendo enviada
            details: Informações adicionais

        Returns:
            Valor do relógio para anexar à mensagem

        Example:
            >>> clock = LamportClock("p1")
            >>> timestamp = clock.send_event("REQUEST_RESOURCE")
            >>> # Anexar timestamp à mensagem
        """
        with self._lock:
            self._clock += 1
            self._total_sends += 1

            event = LamportEvent(
                process_id=self.process_id,
                event_type=f"SEND:{action}",
                clock_value=self._clock,
                timestamp=datetime.now().isoformat(),
                details=details
            )
            self._event_log.append(event)

            return self._clock

    def receive_event(self, msg_timestamp: int, action: str,
                     sender_id: str = "unknown", details: str = "") -> int:
        """
        Atualiza relógio ao receber mensagem

        Args:
            msg_timestamp: Valor do relógio Lamport da mensagem recebida
            action: Nome da ação/mensagem recebida
            sender_id: ID do remetente
            details: Informações adicionais

        Returns:
            Novo valor do relógio

        Example:
            >>> clock = LamportClock("p2")
            >>> # Recebe mensagem com timestamp 5
            >>> new_time = clock.receive_event(5, "REQUEST_RESOURCE")
            >>> print(new_time)
            6  # max(0, 5) + 1
        """
        with self._lock:
            old_clock = self._clock
            self._clock = max(self._clock, msg_timestamp) + 1
            self._total_receives += 1

            event = LamportEvent(
                process_id=self.process_id,
                event_type=f"RECV:{action}",
                clock_value=self._clock,
                timestamp=datetime.now().isoformat(),
                details=f"from {sender_id}: {details}",
                received_clock=msg_timestamp
            )
            self._event_log.append(event)

            return self._clock

    def get_time(self) -> int:
        """
        Obtém o valor atual do relógio (leitura thread-safe)

        Returns:
            Valor atual do relógio

        Note:
            Esta operação NÃO incrementa o relógio
        """
        with self._lock:
            return self._clock

    def compare(self, time1: int, time2: int) -> str:
        """
        Compara dois timestamps de Lamport

        Args:
            time1: Primeiro timestamp
            time2: Segundo timestamp

        Returns:
            "before" se time1 < time2
            "after" se time1 > time2
            "equal" se time1 == time2
            "concurrent" nunca (Lamport não detecta concorrência)

        Note:
            Lamport apenas estabelece ordem total, mas não detecta
            concorrência. Use VectorClock para isso.
        """
        if time1 < time2:
            return "before"
        elif time1 > time2:
            return "after"
        else:
            return "equal"

    def happened_before(self, time1: int, time2: int) -> bool:
        """
        Verifica se evento com time1 aconteceu antes de time2

        Args:
            time1: Timestamp do evento A
            time2: Timestamp do evento B

        Returns:
            True se time1 < time2

        ATENÇÃO:
            True implica que A PODE ter causado B
            False NÃO implica que B causou A (podem ser concorrentes)
        """
        return time1 < time2

    def get_event_log(self, limit: int = None) -> List[LamportEvent]:
        """
        Obtém log de eventos (para debugging)

        Args:
            limit: Número máximo de eventos (None = todos)

        Returns:
            Lista de eventos registrados
        """
        with self._lock:
            if limit is None:
                return self._event_log.copy()
            else:
                return self._event_log[-limit:].copy()

    def get_statistics(self) -> Dict[str, Any]:
        """
        Obtém estatísticas do relógio

        Returns:
            Dicionário com estatísticas:
            - current_time: Valor atual do relógio
            - total_events: Total de eventos
            - internal_ticks: Eventos internos
            - sends: Mensagens enviadas
            - receives: Mensagens recebidas
        """
        with self._lock:
            return {
                'process_id': self.process_id,
                'current_time': self._clock,
                'total_events': len(self._event_log),
                'internal_ticks': self._total_ticks,
                'sends': self._total_sends,
                'receives': self._total_receives
            }

    def reset(self):
        """
        Reseta o relógio (útil para testes)

        ATENÇÃO: Use apenas em ambientes de teste!
        """
        with self._lock:
            self._clock = 0
            self._event_log.clear()
            self._total_ticks = 0
            self._total_sends = 0
            self._total_receives = 0

    def __str__(self) -> str:
        """Representação em string"""
        return f"LamportClock({self.process_id}, L={self.get_time()})"

    def __repr__(self) -> str:
        """Representação para debug"""
        stats = self.get_statistics()
        return (f"LamportClock(process_id='{self.process_id}', "
                f"time={stats['current_time']}, "
                f"events={stats['total_events']})")


def total_order_comparator(event_a: tuple, event_b: tuple) -> int:
    """
    Comparador para ordenação total de eventos

    Args:
        event_a: (lamport_time, process_id)
        event_b: (lamport_time, process_id)

    Returns:
        -1 se event_a < event_b
         0 se event_a == event_b
         1 se event_a > event_b

    Regra de desempate: Se L(a) == L(b), usa process_id lexicográfico

    Example:
        >>> events = [(5, "p2"), (3, "p1"), (5, "p1")]
        >>> sorted_events = sorted(events, key=functools.cmp_to_key(total_order_comparator))
        >>> print(sorted_events)
        [(3, 'p1'), (5, 'p1'), (5, 'p2')]
    """
    time_a, pid_a = event_a
    time_b, pid_b = event_b

    if time_a < time_b:
        return -1
    elif time_a > time_b:
        return 1
    else:
        # Desempate por process ID (ordem lexicográfica)
        if pid_a < pid_b:
            return -1
        elif pid_a > pid_b:
            return 1
        else:
            return 0
