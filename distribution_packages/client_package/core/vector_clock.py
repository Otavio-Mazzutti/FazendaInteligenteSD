"""
Relógio Vetorial (Vector Clock)

Implementa relógios vetoriais para detectar causalidade exata e
identificar eventos concorrentes em sistemas distribuídos.

Regras:
1. Evento interno: V[self] = V[self] + 1
2. Envio: V[self] = V[self] + 1, enviar V completo
3. Recebimento: V[i] = max(V[i], V_msg[i]) para todo i, depois V[self]++

Comparação de vetores:
- V1 ≤ V2 se V1[i] ≤ V2[i] para todo i
- V1 < V2 (happened-before) se V1 ≤ V2 e V1 ≠ V2
- V1 || V2 (concurrent) se nem V1 < V2 nem V2 < V1

Referência:
Fidge, C. (1988). "Timestamps in Message-Passing Systems That
Preserve the Partial Ordering"
Mattern, F. (1988). "Virtual Time and Global States of
Distributed Systems"
"""

import threading
from typing import Dict, List, Tuple, Any
from dataclasses import dataclass, field
from datetime import datetime
from copy import deepcopy


@dataclass
class VectorEvent:
    """Registro de evento com vector clock"""
    process_id: str
    event_type: str
    vector: Dict[str, int]
    timestamp: str
    details: str = ""
    received_vector: Dict[str, int] = None


class VectorClock:
    """
    Implementação de Relógio Vetorial

    Propriedades:
    - Detecta causalidade exata (A → B)
    - Detecta concorrência (A || B)
    - Cada processo mantém vetor com clock de todos os processos

    Estrutura do vetor:
        {"process-01": 5, "process-02": 3, "process-03": 7}

    Exemplo de uso:
        # Inicializar com lista de todos os processos
        processes = ["drone-01", "drone-02", "drone-03"]
        clock = VectorClock("drone-01", processes)

        # Evento interno
        clock.tick("capture_image")

        # Envio
        vector = clock.send_event("REQUEST_LANDING")
        msg = create_message(..., vector_timestamp=vector)

        # Recebimento
        clock.receive_event(msg.vector_timestamp, "GRANT_LANDING")

        # Comparar eventos
        relation = clock.compare(vector1, vector2)
        if relation == "concurrent":
            print("Eventos são concorrentes!")
    """

    def __init__(self, process_id: str, all_process_ids: List[str]):
        """
        Inicializa relógio vetorial

        Args:
            process_id: ID deste processo
            all_process_ids: Lista de IDs de TODOS os processos no sistema

        Example:
            >>> clock = VectorClock("p1", ["p1", "p2", "p3"])
            >>> print(clock.get_vector())
            {'p1': 0, 'p2': 0, 'p3': 0}
        """
        self.process_id = process_id
        self.processes = sorted(all_process_ids)  # Ordem consistente

        if process_id not in self.processes:
            raise ValueError(f"process_id '{process_id}' must be in all_process_ids")

        self.my_index = self.processes.index(process_id)

        # Inicializa vetor com zeros
        self._vector: Dict[str, int] = {pid: 0 for pid in self.processes}
        self._lock = threading.Lock()
        self._event_log: List[VectorEvent] = []

        # Estatísticas
        self._total_ticks = 0
        self._total_sends = 0
        self._total_receives = 0

    def tick(self, event_type: str = "internal", details: str = "") -> Dict[str, int]:
        """
        Incrementa relógio para evento interno

        Args:
            event_type: Tipo do evento
            details: Detalhes do evento

        Returns:
            Cópia do vetor atualizado

        Example:
            >>> clock = VectorClock("p1", ["p1", "p2"])
            >>> v = clock.tick("process_data")
            >>> print(v)
            {'p1': 1, 'p2': 0}
        """
        with self._lock:
            self._vector[self.process_id] += 1
            self._total_ticks += 1

            event = VectorEvent(
                process_id=self.process_id,
                event_type=event_type,
                vector=self._vector.copy(),
                timestamp=datetime.now().isoformat(),
                details=details
            )
            self._event_log.append(event)

            return self._vector.copy()

    def send_event(self, action: str, details: str = "") -> Dict[str, int]:
        """
        Incrementa relógio para envio de mensagem

        Args:
            action: Nome da ação/mensagem
            details: Informações adicionais

        Returns:
            Cópia do vetor para anexar à mensagem

        Example:
            >>> clock = VectorClock("p1", ["p1", "p2"])
            >>> v = clock.send_event("REQUEST")
            >>> # Anexar v à mensagem
        """
        with self._lock:
            self._vector[self.process_id] += 1
            self._total_sends += 1

            event = VectorEvent(
                process_id=self.process_id,
                event_type=f"SEND:{action}",
                vector=self._vector.copy(),
                timestamp=datetime.now().isoformat(),
                details=details
            )
            self._event_log.append(event)

            return self._vector.copy()

    def receive_event(self, msg_vector: Dict[str, int], action: str,
                     sender_id: str = "unknown", details: str = "") -> Dict[str, int]:
        """
        Atualiza vetor ao receber mensagem

        Args:
            msg_vector: Vetor recebido na mensagem
            action: Nome da ação/mensagem
            sender_id: ID do remetente
            details: Informações adicionais

        Returns:
            Novo vetor atualizado

        Algorithm:
            Para cada processo i:
                V[i] = max(V[i], msg_V[i])
            V[self]++

        Example:
            >>> clock = VectorClock("p2", ["p1", "p2"])
            >>> msg_v = {"p1": 5, "p2": 0}
            >>> new_v = clock.receive_event(msg_v, "REQUEST")
            >>> print(new_v)
            {'p1': 5, 'p2': 1}  # max(0,5)=5, max(0,0)+1=1
        """
        with self._lock:
            # Merge: V[i] = max(V[i], msg_V[i]) para todo i
            for pid in self.processes:
                if pid in msg_vector:
                    self._vector[pid] = max(self._vector[pid], msg_vector[pid])

            # Incrementa próprio clock
            self._vector[self.process_id] += 1
            self._total_receives += 1

            event = VectorEvent(
                process_id=self.process_id,
                event_type=f"RECV:{action}",
                vector=self._vector.copy(),
                timestamp=datetime.now().isoformat(),
                details=f"from {sender_id}: {details}",
                received_vector=msg_vector.copy()
            )
            self._event_log.append(event)

            return self._vector.copy()

    def get_vector(self) -> Dict[str, int]:
        """
        Obtém cópia do vetor atual (thread-safe)

        Returns:
            Cópia do vetor
        """
        with self._lock:
            return self._vector.copy()

    def compare(self, v1: Dict[str, int], v2: Dict[str, int]) -> str:
        """
        Compara dois vetores para determinar relação causal

        Args:
            v1: Primeiro vetor
            v2: Segundo vetor

        Returns:
            "happened-before" se v1 → v2 (v1 < v2)
            "happened-after" se v2 → v1 (v2 < v1)
            "concurrent" se v1 || v2 (nenhum causou o outro)
            "equal" se v1 == v2

        Algorithm:
            v1 ≤ v2 se v1[i] ≤ v2[i] para todo i
            v1 < v2 se v1 ≤ v2 e v1 ≠ v2

        Example:
            >>> clock = VectorClock("p1", ["p1", "p2", "p3"])
            >>> v1 = {"p1": 2, "p2": 0, "p3": 0}
            >>> v2 = {"p1": 0, "p2": 3, "p3": 0}
            >>> print(clock.compare(v1, v2))
            concurrent  # Nenhum causou o outro
        """
        # Garante que ambos vetores têm todos os processos
        all_processes = set(self.processes)

        # Verifica v1 ≤ v2
        all_leq = all(v1.get(p, 0) <= v2.get(p, 0) for p in all_processes)

        # Verifica v1 ≥ v2
        all_geq = all(v1.get(p, 0) >= v2.get(p, 0) for p in all_processes)

        if all_leq and all_geq:
            return "equal"
        elif all_leq:
            return "happened-before"  # v1 → v2
        elif all_geq:
            return "happened-after"   # v2 → v1
        else:
            return "concurrent"       # v1 || v2

    def happened_before(self, v1: Dict[str, int], v2: Dict[str, int]) -> bool:
        """
        Verifica se v1 aconteceu antes de v2

        Args:
            v1: Vetor do evento A
            v2: Vetor do evento B

        Returns:
            True se A → B (causalmente relacionado)
            False caso contrário
        """
        return self.compare(v1, v2) == "happened-before"

    def is_concurrent(self, v1: Dict[str, int], v2: Dict[str, int]) -> bool:
        """
        Verifica se dois eventos são concorrentes

        Args:
            v1: Vetor do evento A
            v2: Vetor do evento B

        Returns:
            True se A || B (eventos independentes)
            False se há relação causal
        """
        return self.compare(v1, v2) == "concurrent"

    def merge(self, other_vector: Dict[str, int]) -> Dict[str, int]:
        """
        Mescla outro vetor com o atual (útil para sincronização)

        Args:
            other_vector: Vetor de outro processo

        Returns:
            Novo vetor mesclado

        Algorithm:
            V[i] = max(V[i], other_V[i]) para todo i
            V[self]++
        """
        with self._lock:
            for pid in self.processes:
                if pid in other_vector:
                    self._vector[pid] = max(self._vector[pid], other_vector[pid])

            self._vector[self.process_id] += 1

            return self._vector.copy()

    def get_event_log(self, limit: int = None) -> List[VectorEvent]:
        """
        Obtém log de eventos (para debugging)

        Args:
            limit: Número máximo de eventos (None = todos)

        Returns:
            Lista de eventos
        """
        with self._lock:
            if limit is None:
                return deepcopy(self._event_log)
            else:
                return deepcopy(self._event_log[-limit:])

    def get_statistics(self) -> Dict[str, Any]:
        """
        Obtém estatísticas do relógio

        Returns:
            Dicionário com estatísticas
        """
        with self._lock:
            return {
                'process_id': self.process_id,
                'vector': self._vector.copy(),
                'own_time': self._vector[self.process_id],
                'total_events': len(self._event_log),
                'internal_ticks': self._total_ticks,
                'sends': self._total_sends,
                'receives': self._total_receives
            }

    def reset(self):
        """
        Reseta o relógio (apenas para testes)
        """
        with self._lock:
            self._vector = {pid: 0 for pid in self.processes}
            self._event_log.clear()
            self._total_ticks = 0
            self._total_sends = 0
            self._total_receives = 0

    def format_vector(self, vector: Dict[str, int] = None,
                     short_names: bool = True) -> str:
        """
        Formata vetor para exibição

        Args:
            vector: Vetor a formatar (None = vetor atual)
            short_names: Se True, abrevia IDs de processos

        Returns:
            String formatada

        Example:
            >>> clock = VectorClock("drone-01", ["drone-01", "drone-02"])
            >>> print(clock.format_vector(short_names=True))
            {d1:0, d2:0}
        """
        if vector is None:
            vector = self.get_vector()

        if short_names:
            # Abrevia IDs: "drone-01" -> "d1", "tractor-02" -> "t2"
            items = []
            for pid in sorted(vector.keys()):
                # Pega primeiras letras e número
                parts = pid.split('-')
                if len(parts) >= 2:
                    short = parts[0][0] + parts[1]
                else:
                    short = pid[:3]
                items.append(f"{short}:{vector[pid]}")
            return "{" + ", ".join(items) + "}"
        else:
            items = [f"{pid}:{vector[pid]}" for pid in sorted(vector.keys())]
            return "{" + ", ".join(items) + "}"

    def __str__(self) -> str:
        """Representação em string"""
        return f"VectorClock({self.process_id}, V={self.format_vector()})"

    def __repr__(self) -> str:
        """Representação para debug"""
        stats = self.get_statistics()
        return (f"VectorClock(process_id='{self.process_id}', "
                f"vector={stats['vector']}, "
                f"events={stats['total_events']})")


def find_concurrent_events(events: List[Tuple[str, Dict[str, int]]],
                          processes: List[str]) -> List[Tuple[int, int]]:
    """
    Encontra todos os pares de eventos concorrentes em um log

    Args:
        events: Lista de (event_id, vector)
        processes: Lista de IDs de processos

    Returns:
        Lista de pares (i, j) de índices de eventos concorrentes

    Example:
        >>> events = [
        ...     ("e1", {"p1": 1, "p2": 0}),
        ...     ("e2", {"p1": 0, "p2": 1}),
        ...     ("e3", {"p1": 2, "p2": 1})
        ... ]
        >>> concurrent = find_concurrent_events(events, ["p1", "p2"])
        >>> print(concurrent)
        [(0, 1)]  # e1 e e2 são concorrentes
    """
    clock = VectorClock(processes[0], processes)
    concurrent_pairs = []

    for i in range(len(events)):
        for j in range(i + 1, len(events)):
            _, v1 = events[i]
            _, v2 = events[j]

            if clock.is_concurrent(v1, v2):
                concurrent_pairs.append((i, j))

    return concurrent_pairs
