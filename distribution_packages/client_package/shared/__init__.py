"""
Código compartilhado entre componentes
"""

from .message_protocol_v2 import (
    MessageType,
    MessagePriority,
    Message,
    CommandMessage,
    EventMessage,
    QueryMessage,
    MessageFactory,
    Actions,
    Events,
    Queries
)

__all__ = [
    'MessageType',
    'MessagePriority',
    'Message',
    'CommandMessage',
    'EventMessage',
    'QueryMessage',
    'MessageFactory',
    'Actions',
    'Events',
    'Queries'
]
