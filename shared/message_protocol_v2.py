"""
Sistema de Protocolo de Mensagens - Etapa 4 (V2)

Estende o protocolo da Etapa 3 com suporte para relógios lógicos:
- Relógios de Lamport (lamport_timestamp)
- Relógios Vetoriais (vector_timestamp)

Mantém compatibilidade com Etapa 3 (campos opcionais).
"""

from enum import Enum
from dataclasses import dataclass, asdict, field
from typing import Any, Dict, Optional
from datetime import datetime
import json


class MessageType(Enum):
    """Tipos de mensagens no sistema"""
    COMMAND = "COMMAND"  # Solicita ação
    EVENT = "EVENT"      # Notifica mudança
    QUERY = "QUERY"      # Solicita informação


class MessagePriority(Enum):
    """Prioridade das mensagens"""
    LOW = 0
    NORMAL = 1
    HIGH = 2
    CRITICAL = 3


@dataclass
class Message:
    """
    Estrutura base para todas as mensagens do sistema

    Novos campos da Etapa 4:
        lamport_timestamp: Timestamp do relógio de Lamport
        vector_timestamp: Vetor do relógio vetorial

    Attributes (Etapa 3 mantidos):
        message_type: Tipo da mensagem (COMMAND, EVENT, QUERY)
        sender_id: Identificador do remetente
        recipient_id: Destinatário (None = broadcast)
        action: Nome da ação/evento
        payload: Dados da mensagem
        timestamp: Timestamp físico (ISO 8601)
        message_id: ID único da mensagem
        correlation_id: Para correlacionar request/response
        priority: Prioridade da mensagem

    New Attributes (Etapa 4):
        lamport_timestamp: Timestamp lógico de Lamport
        vector_timestamp: Vetor do relógio vetorial
    """
    message_type: str
    sender_id: str
    action: str
    payload: Dict[str, Any]
    recipient_id: Optional[str] = None
    timestamp: str = None
    message_id: str = None
    correlation_id: Optional[str] = None
    priority: int = MessagePriority.NORMAL.value

    # Novos campos da Etapa 4
    lamport_timestamp: int = 0
    vector_timestamp: Dict[str, int] = field(default_factory=dict)

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now().isoformat()
        if self.message_id is None:
            import uuid
            self.message_id = str(uuid.uuid4())

    def to_dict(self) -> Dict[str, Any]:
        """Converte mensagem para dicionário"""
        return asdict(self)

    def to_json(self) -> str:
        """Converte mensagem para JSON"""
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Message':
        """Cria mensagem a partir de dicionário"""
        return cls(**data)

    @classmethod
    def from_json(cls, json_str: str) -> 'Message':
        """Cria mensagem a partir de JSON"""
        return cls.from_dict(json.loads(json_str))

    def get_lamport(self) -> int:
        """Obtém timestamp de Lamport (compatibilidade)"""
        return self.lamport_timestamp

    def get_vector(self) -> Dict[str, int]:
        """Obtém vetor clock (compatibilidade)"""
        return self.vector_timestamp.copy() if self.vector_timestamp else {}


class CommandMessage(Message):
    """
    Mensagem de COMANDO - Solicita uma ação

    Exemplos:
    - PROCESSAR_DADOS: Solicita processamento de dados
    - INICIAR_SENSOR: Solicita ativação de sensor
    - MUTEX_REQUEST: Solicita acesso exclusivo a recurso
    - ELECTION: Inicia eleição de líder
    """
    def __init__(self, sender_id: str, action: str, payload: Dict[str, Any],
                 recipient_id: Optional[str] = None,
                 lamport_timestamp: int = 0,
                 vector_timestamp: Dict[str, int] = None,
                 **kwargs):
        if vector_timestamp is None:
            vector_timestamp = {}
        super().__init__(
            message_type=MessageType.COMMAND.value,
            sender_id=sender_id,
            action=action,
            payload=payload,
            recipient_id=recipient_id,
            lamport_timestamp=lamport_timestamp,
            vector_timestamp=vector_timestamp,
            **kwargs
        )


class EventMessage(Message):
    """
    Mensagem de EVENTO - Notifica sobre algo que aconteceu

    Exemplos:
    - DADOS_CAPTURADOS: Sensor capturou dados
    - SENSOR_INICIADO: Sensor foi ativado
    - MUTEX_OK: Permissão concedida
    - COORDINATOR: Anúncio de novo líder
    - HEARTBEAT: Sinal de vida
    """
    def __init__(self, sender_id: str, action: str, payload: Dict[str, Any],
                 recipient_id: Optional[str] = None,
                 lamport_timestamp: int = 0,
                 vector_timestamp: Dict[str, int] = None,
                 **kwargs):
        if vector_timestamp is None:
            vector_timestamp = {}
        super().__init__(
            message_type=MessageType.EVENT.value,
            sender_id=sender_id,
            action=action,
            payload=payload,
            recipient_id=recipient_id,
            lamport_timestamp=lamport_timestamp,
            vector_timestamp=vector_timestamp,
            **kwargs
        )


class QueryMessage(Message):
    """
    Mensagem de CONSULTA - Solicita informação

    Exemplos:
    - OBTER_STATUS: Solicita status do serviço
    - LISTAR_SERVICOS: Solicita lista de serviços
    - DESCOBRIR_SERVICO: Busca serviços por tipo
    """
    def __init__(self, sender_id: str, action: str, payload: Dict[str, Any],
                 recipient_id: Optional[str] = None,
                 lamport_timestamp: int = 0,
                 vector_timestamp: Dict[str, int] = None,
                 **kwargs):
        if vector_timestamp is None:
            vector_timestamp = {}
        super().__init__(
            message_type=MessageType.QUERY.value,
            sender_id=sender_id,
            action=action,
            payload=payload,
            recipient_id=recipient_id,
            lamport_timestamp=lamport_timestamp,
            vector_timestamp=vector_timestamp,
            **kwargs
        )


class MessageFactory:
    """Fábrica para criar mensagens de forma conveniente"""

    @staticmethod
    def create_command(sender_id: str, action: str, payload: Dict[str, Any],
                      recipient_id: Optional[str] = None,
                      lamport_timestamp: int = 0,
                      vector_timestamp: Dict[str, int] = None,
                      **kwargs) -> CommandMessage:
        """
        Cria mensagem de comando

        Args:
            sender_id: ID do remetente
            action: Nome da ação
            payload: Dados da mensagem
            recipient_id: ID do destinatário (None = broadcast)
            lamport_timestamp: Timestamp de Lamport
            vector_timestamp: Vetor clock
            **kwargs: Outros campos (priority, correlation_id, etc.)

        Returns:
            CommandMessage criada
        """
        return CommandMessage(sender_id, action, payload, recipient_id,
                            lamport_timestamp, vector_timestamp, **kwargs)

    @staticmethod
    def create_event(sender_id: str, action: str, payload: Dict[str, Any],
                    recipient_id: Optional[str] = None,
                    lamport_timestamp: int = 0,
                    vector_timestamp: Dict[str, int] = None,
                    **kwargs) -> EventMessage:
        """
        Cria mensagem de evento

        Args:
            sender_id: ID do remetente
            action: Nome do evento
            payload: Dados do evento
            recipient_id: ID do destinatário (None = broadcast)
            lamport_timestamp: Timestamp de Lamport
            vector_timestamp: Vetor clock
            **kwargs: Outros campos

        Returns:
            EventMessage criada
        """
        return EventMessage(sender_id, action, payload, recipient_id,
                          lamport_timestamp, vector_timestamp, **kwargs)

    @staticmethod
    def create_query(sender_id: str, action: str, payload: Dict[str, Any],
                    recipient_id: Optional[str] = None,
                    lamport_timestamp: int = 0,
                    vector_timestamp: Dict[str, int] = None,
                    **kwargs) -> QueryMessage:
        """
        Cria mensagem de consulta

        Args:
            sender_id: ID do remetente
            action: Nome da consulta
            payload: Parâmetros da consulta
            recipient_id: ID do destinatário
            lamport_timestamp: Timestamp de Lamport
            vector_timestamp: Vetor clock
            **kwargs: Outros campos

        Returns:
            QueryMessage criada
        """
        return QueryMessage(sender_id, action, payload, recipient_id,
                          lamport_timestamp, vector_timestamp, **kwargs)


# Constantes de Ações/Eventos comuns no sistema

class Actions:
    """Ações (comandos) disponíveis no sistema"""
    # Etapa 3 (mantidos)
    INICIAR_SENSOR = "INICIAR_SENSOR"
    PARAR_SENSOR = "PARAR_SENSOR"
    PROCESSAR_DADOS = "PROCESSAR_DADOS"
    REGISTRAR_SERVICO = "REGISTRAR_SERVICO"
    REMOVER_SERVICO = "REMOVER_SERVICO"
    HEALTH_CHECK = "HEALTH_CHECK"

    # Etapa 4 (novos)
    CONTROLAR_PIVO = "CONTROLAR_PIVO"

    # Mutual Exclusion (Ricart-Agrawala)
    MUTEX_REQUEST = "MUTEX_REQUEST"
    MUTEX_OK = "MUTEX_OK"

    # Leader Election (Bully)
    ELECTION = "ELECTION"
    ELECTION_OK = "ELECTION_OK"

    # Drone actions
    REQUEST_LANDING = "REQUEST_LANDING"
    GRANT_LANDING = "GRANT_LANDING"
    RELEASE_PAD = "RELEASE_PAD"
    ASSIGN_TASK = "ASSIGN_TASK"

    # Tractor actions
    REQUEST_SILO = "REQUEST_SILO"
    GRANT_SILO = "GRANT_SILO"
    RELEASE_SILO = "RELEASE_SILO"
    ASSIGN_ZONE = "ASSIGN_ZONE"


class Events:
    """Eventos que ocorrem no sistema"""
    # Etapa 3 (mantidos)
    SENSOR_INICIADO = "SENSOR_INICIADO"
    SENSOR_PARADO = "SENSOR_PARADO"
    DADOS_CAPTURADOS = "DADOS_CAPTURADOS"
    DADOS_PROCESSADOS = "DADOS_PROCESSADOS"
    SERVICO_REGISTRADO = "SERVICO_REGISTRADO"
    SERVICO_REMOVIDO = "SERVICO_REMOVIDO"
    ERRO_OCORRIDO = "ERRO_OCORRIDO"
    HEARTBEAT = "HEARTBEAT"

    # Etapa 4 (novos)
    # Leader Election
    COORDINATOR = "COORDINATOR"
    LEADER_HEARTBEAT = "LEADER_HEARTBEAT"
    LEADER_CHANGED = "LEADER_CHANGED"

    # Drone events
    DRONE_LANDED = "DRONE_LANDED"
    DRONE_TAKEOFF = "DRONE_TAKEOFF"
    PATROL_COMPLETE = "PATROL_COMPLETE"
    BATTERY_LOW = "BATTERY_LOW"

    # Tractor events
    HARVEST_COMPLETE = "HARVEST_COMPLETE"
    ZONE_ASSIGNED = "ZONE_ASSIGNED"
    SILO_LOADED = "SILO_LOADED"

    # Weather events
    WEATHER_ALERT = "WEATHER_ALERT"
    TEMPERATURE_SPIKE = "TEMPERATURE_SPIKE"
    FORECAST_UPDATED = "FORECAST_UPDATED"


class Queries:
    """Consultas disponíveis no sistema"""
    # Etapa 3 (mantidos)
    OBTER_STATUS = "OBTER_STATUS"
    LISTAR_SERVICOS = "LISTAR_SERVICOS"
    OBTER_ESTATISTICAS = "OBTER_ESTATISTICAS"
    DESCOBRIR_SERVICO = "DESCOBRIR_SERVICO"

    # Etapa 4 (novos)
    GET_LEADER = "GET_LEADER"
    GET_MUTEX_QUEUE = "GET_MUTEX_QUEUE"
    GET_VECTOR_CLOCK = "GET_VECTOR_CLOCK"


if __name__ == "__main__":
    # Exemplo de uso com relógios lógicos
    print("=== Exemplos de Mensagens com Relógios Lógicos ===\n")

    # Comando com Lamport
    cmd = MessageFactory.create_command(
        sender_id="drone-01",
        action=Actions.REQUEST_LANDING,
        payload={"battery": 15, "priority": "URGENT"},
        recipient_id="landing-pad",
        lamport_timestamp=42,
        priority=MessagePriority.HIGH.value
    )
    print("COMANDO (com Lamport):")
    print(f"  Action: {cmd.action}")
    print(f"  Sender: {cmd.sender_id}")
    print(f"  Lamport: {cmd.lamport_timestamp}")
    print()

    # Evento com Vector Clock
    evt = MessageFactory.create_event(
        sender_id="drone-01",
        action=Events.PATROL_COMPLETE,
        payload={"zone": "Zone-North", "anomalies_detected": 0},
        lamport_timestamp=43,
        vector_timestamp={"drone-01": 43, "drone-02": 38, "drone-03": 40}
    )
    print("EVENTO (com Vector Clock):")
    print(f"  Action: {evt.action}")
    print(f"  Sender: {evt.sender_id}")
    print(f"  Lamport: {evt.lamport_timestamp}")
    print(f"  Vector: {evt.vector_timestamp}")
    print()

    # Mutex Request
    mutex_req = MessageFactory.create_command(
        sender_id="tractor-01",
        action=Actions.MUTEX_REQUEST,
        payload={"resource": "silo-port", "request_timestamp": 25},
        lamport_timestamp=25,
        vector_timestamp={"tractor-01": 25, "tractor-02": 20, "tractor-03": 22}
    )
    print("MUTEX REQUEST:")
    print(f"  Resource: {mutex_req.payload['resource']}")
    print(f"  Lamport: {mutex_req.lamport_timestamp}")
    print(f"  Vector: {mutex_req.vector_timestamp}")
    print()

    # Election message
    election = MessageFactory.create_command(
        sender_id="drone-02",
        action=Actions.ELECTION,
        payload={"group": "drone-fleet", "reason": "leader_timeout"},
        recipient_id="drone-03",
        lamport_timestamp=150
    )
    print("ELECTION:")
    print(f"  From: {election.sender_id}")
    print(f"  To: {election.recipient_id}")
    print(f"  Group: {election.payload['group']}")
    print(f"  Lamport: {election.lamport_timestamp}")
