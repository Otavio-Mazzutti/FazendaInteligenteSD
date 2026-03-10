"""
Kafka Library - Etapa 5
Sistema Distribuído com Middleware Kafka
"""

from .kafka_adapter import KafkaMessageAdapter, MessageRouterAdapter
from .topics import KafkaTopics, MessageKeys, ConsumerGroups

__all__ = [
    'KafkaMessageAdapter',
    'MessageRouterAdapter',
    'KafkaTopics',
    'MessageKeys',
    'ConsumerGroups'
]
