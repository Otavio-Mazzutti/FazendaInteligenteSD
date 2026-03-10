"""
Definição de Tópicos Kafka para Sistema Distribuído
Etapa 5 - Integração Kafka

Tópicos organizados por funcionalidade:
- Comandos e eventos gerais
- Algoritmos distribuídos (mutex, election)
- Monitoramento e logs
"""

from enum import Enum
from typing import Dict, List


class KafkaTopics(Enum):
    """Tópicos Kafka do sistema"""

    # === COMUNICAÇÃO GERAL ===
    COMMANDS = "plantation.commands"          # Comandos entre componentes
    EVENTS = "plantation.events"             # Eventos do sistema
    STATUS = "plantation.status"             # Status dos componentes

    # === ALGORITMOS DISTRIBUÍDOS ===
    MUTEX_REQUESTS = "plantation.mutex.requests"    # Ricart-Agrawala requests
    MUTEX_REPLIES = "plantation.mutex.replies"      # Ricart-Agrawala replies
    ELECTION = "plantation.election"                  # Bully election messages
    HEARTBEAT = "plantation.heartbeat"               # Leader heartbeats

    # === MONITORAMENTO ===
    METRICS = "plantation.metrics"           # Métricas dos componentes
    LOGS = "plantation.logs"                 # Logs detalhados
    CLOCKS = "plantation.clocks"             # Sincronização de relógios

    # === RECURSOS COMPARTILHADOS ===
    LANDING_PAD = "plantation.resources.landing_pad"  # Landing pad mutex
    SILO_PORT = "plantation.resources.silo_port"      # Silo port mutex
    WATER_TANK = "plantation.resources.water_tank"    # Water tank mutex (novo)


class TopicConfig:
    """Configuração dos tópicos Kafka"""

    # Configurações padrão para todos os tópicos
    DEFAULT_CONFIG = {
        'num_partitions': 3,
        'replication_factor': 1,
        'config': {
            'retention.ms': 86400000,  # 24 horas
            'compression.type': 'gzip'
        }
    }

    # Configurações específicas por tópico
    TOPIC_CONFIGS: Dict[KafkaTopics, Dict] = {
        # Tópicos de alta frequência - menor retenção
        KafkaTopics.HEARTBEAT: {
            'num_partitions': 1,
            'config': {
                'retention.ms': 3600000,  # 1 hora
                'compression.type': 'gzip'
            }
        },

        # Tópicos críticos - maior replicação se cluster maior
        KafkaTopics.ELECTION: {
            'num_partitions': 1,  # Eleição deve ser ordenada
            'config': {
                'retention.ms': 86400000,
                'compression.type': 'gzip'
            }
        },

        # Logs - maior retenção
        KafkaTopics.LOGS: {
            'num_partitions': 5,
            'config': {
                'retention.ms': 604800000,  # 7 dias
                'compression.type': 'gzip'
            }
        }
    }

    @classmethod
    def get_config(cls, topic: KafkaTopics) -> Dict:
        """Retorna configuração específica do tópico"""
        config = cls.DEFAULT_CONFIG.copy()
        if topic in cls.TOPIC_CONFIGS:
            specific_config = cls.TOPIC_CONFIGS[topic]
            config.update(specific_config)
        return config

    @classmethod
    def get_all_topics(cls) -> List[str]:
        """Retorna lista de todos os tópicos"""
        return [topic.value for topic in KafkaTopics]


class MessageKeys:
    """Chaves para particionamento de mensagens"""

    @staticmethod
    def for_component(component_id: str) -> str:
        """Chave baseada no ID do componente"""
        return f"component.{component_id}"

    @staticmethod
    def for_resource(resource_name: str) -> str:
        """Chave baseada no nome do recurso"""
        return f"resource.{resource_name}"

    @staticmethod
    def for_election_group(group_name: str) -> str:
        """Chave baseada no grupo de eleição"""
        return f"election.{group_name}"

    @staticmethod
    def for_mutex(resource_name: str, process_id: str) -> str:
        """Chave para mutex (garante ordem por recurso)"""
        return f"mutex.{resource_name}"


# Grupos de consumidores
class ConsumerGroups:
    """Grupos de consumidores Kafka"""

    # Cada tipo de componente tem seu grupo
    TRACTORS = "plantation.tractors"
    DRONES = "plantation.drones"
    WEATHER_STATIONS = "plantation.weather_stations"
    PIVOT_SYSTEMS = "plantation.pivot_systems"
    DASHBOARD = "plantation.dashboard"
    COORDINATOR = "plantation.coordinator"

    # Grupos especializados para algoritmos
    MUTEX_PARTICIPANTS = "plantation.mutex.participants"
    ELECTION_PARTICIPANTS = "plantation.election.participants"
    MONITORING = "plantation.monitoring"