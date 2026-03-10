"""
Kafka Message Adapter - Etapa 5
Sistema Distribuído com Middleware Kafka

Funcionalidades:
- Substitui MessageRouter centralizado por Kafka
- Mantém compatibilidade com algoritmos da Etapa 4
- Produção e consumo de mensagens via Kafka
- Serialização com timestamps lógicos
"""

import json
import threading
import time
import logging
from typing import Dict, List, Callable, Optional, Any
from queue import Queue, Empty
from dataclasses import asdict
import sys
import os

# Importar protocolo de mensagens existente
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from shared import Message, MessageFactory
from kafkalib.topics import KafkaTopics, MessageKeys, ConsumerGroups

try:
    from kafka import KafkaProducer, KafkaConsumer, TopicPartition
    from kafkalib.errors import KafkaError
    KAFKA_AVAILABLE = True
except ImportError:
    # Fallback para desenvolvimento sem Kafka
    KAFKA_AVAILABLE = False
    print("⚠️  Kafka não disponível - usando simulação local")

    # Mock classes para fallback
    class KafkaProducer:
        def __init__(self, **kwargs):
            pass
        def send(self, topic, value, key=None):
            pass
        def flush(self, timeout=None):
            pass
        def close(self):
            pass

    class KafkaConsumer:
        def __init__(self, **kwargs):
            pass
        def subscribe(self, topics):
            pass
        def poll(self, timeout_ms=1000):
            return {}
        def close(self):
            pass

    class TopicPartition:
        def __init__(self, topic, partition):
            self.topic = topic
            self.partition = partition


class KafkaConfig:
    """Configuração do Kafka"""

    BOOTSTRAP_SERVERS = ['localhost:9092']
    AUTO_OFFSET_RESET = 'earliest'
    ENABLE_AUTO_COMMIT = True
    VALUE_SERIALIZER = lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
    VALUE_DESERIALIZER = lambda m: json.loads(m.decode('utf-8'))


class MessageEnvelope:
    """Envelope para mensagens com metadados Kafka"""

    def __init__(self, message: Message, kafka_key: str = None,
                 partition: int = None):
        self.message = message
        self.kafka_key = kafka_key
        self.partition = partition
        self.sent_at = time.time()

    def to_dict(self) -> Dict:
        """Converte para dicionário para serialização"""
        return {
            'message': asdict(self.message),
            'kafka_key': self.kafka_key,
            'partition': self.partition,
            'sent_at': self.sent_at
        }

    @classmethod
    def from_dict(cls, data: Dict) -> 'MessageEnvelope':
        """Cria envelope a partir de dicionário"""
        msg_data = data['message']

        # Reconstrói Message
        message = Message(
            message_type=msg_data['message_type'],
            sender_id=msg_data['sender_id'],
            recipient_id=msg_data.get('recipient_id'),
            action=msg_data['action'],
            payload=msg_data.get('payload', {}),
            timestamp=msg_data['timestamp'],
            message_id=msg_data['message_id'],
            correlation_id=msg_data.get('correlation_id'),
            lamport_timestamp=msg_data.get('lamport_timestamp'),
            vector_timestamp=msg_data.get('vector_timestamp'),
            priority=msg_data.get('priority', 1)
        )

        envelope = cls(message, data.get('kafka_key'), data.get('partition'))
        envelope.sent_at = data.get('sent_at', time.time())
        return envelope


class KafkaMessageAdapter:
    """
    Adapter que integra Kafka com os algoritmos da Etapa 4

    Funcionalidades:
    - Produz/consome mensagens via Kafka
    - Mantém interface compatível com MessageRouter
    - Roteamento inteligente por tópicos
    - Preserva semântica dos relógios lógicos

    Example:
        adapter = KafkaMessageAdapter("tractor-01", ["tractors"])
        adapter.register_handler(Events.TASK_ASSIGNED, handle_task)
        adapter.start()

        # Enviar mensagem (interface compatível)
        adapter.send_message(msg)
    """

    def __init__(self, component_id: str, consumer_groups: List[str],
                 kafka_config: Dict = None):
        """
        Inicializa adapter

        Args:
            component_id: ID único do componente
            consumer_groups: Grupos de consumidores para escutar
            kafka_config: Configuração customizada do Kafka
        """
        self.component_id = component_id
        self.consumer_groups = consumer_groups
        self.kafka_config = kafka_config or {}

        # Estado interno
        self.running = False
        self.message_handlers: Dict[str, List[Callable]] = {}
        self.statistics = {
            'messages_sent': 0,
            'messages_received': 0,
            'errors': 0,
            'last_activity': None
        }

        # Kafka clients
        self.producer = None
        self.consumers: Dict[str, KafkaConsumer] = {}
        self.consumer_threads: List[threading.Thread] = []

        # Thread safety
        self.lock = threading.Lock()

        # Setup logging
        self.logger = logging.getLogger(f"KafkaAdapter.{component_id}")

        # Fallback local para desenvolvimento
        if not KAFKA_AVAILABLE:
            self._init_local_fallback()

    def _init_local_fallback(self):
        """Inicializa fallback local quando Kafka não está disponível"""
        self._local_message_queue = Queue()
        self._local_handlers = []
        self.logger.warning("Usando fallback local - Kafka não disponível")

    def start(self):
        """Inicia adapter e conexões Kafka"""
        if self.running:
            return

        self.running = True
        self.logger.info(f"Iniciando Kafka adapter para {self.component_id}")

        if KAFKA_AVAILABLE:
            self._start_kafka()
        else:
            self._start_local_fallback()

    def _start_kafka(self):
        """Inicia conexões Kafka reais"""
        try:
            # Configurar producer
            producer_config = {
                'bootstrap_servers': KafkaConfig.BOOTSTRAP_SERVERS,
                'value_serializer': KafkaConfig.VALUE_SERIALIZER,
                'key_serializer': lambda k: k.encode('utf-8') if k else None,
                **self.kafka_config.get('producer', {})
            }
            self.producer = KafkaProducer(**producer_config)

            # Configurar consumers por grupo
            for group in self.consumer_groups:
                consumer_config = {
                    'bootstrap_servers': KafkaConfig.BOOTSTRAP_SERVERS,
                    'group_id': group,
                    'auto_offset_reset': KafkaConfig.AUTO_OFFSET_RESET,
                    'enable_auto_commit': KafkaConfig.ENABLE_AUTO_COMMIT,
                    'value_deserializer': KafkaConfig.VALUE_DESERIALIZER,
                    **self.kafka_config.get('consumer', {})
                }

                consumer = KafkaConsumer(**consumer_config)

                # Subscrever tópicos relevantes para o grupo
                topics = self._get_topics_for_group(group)
                consumer.subscribe(topics)

                self.consumers[group] = consumer

                # Thread de consumo
                thread = threading.Thread(
                    target=self._consume_messages,
                    args=(group, consumer),
                    daemon=True,
                    name=f"KafkaConsumer-{group}"
                )
                thread.start()
                self.consumer_threads.append(thread)

                self.logger.info(f"Consumer {group} subscrito a: {topics}")

            self.logger.info("Kafka adapter iniciado com sucesso")

        except Exception as e:
            self.logger.error(f"Erro ao iniciar Kafka: {e}")
            self.statistics['errors'] += 1
            # Fallback para local
            self._init_local_fallback()
            self._start_local_fallback()

    def _start_local_fallback(self):
        """Inicia fallback local"""
        thread = threading.Thread(
            target=self._process_local_messages,
            daemon=True,
            name=f"LocalMessageProcessor-{self.component_id}"
        )
        thread.start()
        self.consumer_threads.append(thread)

    def _get_topics_for_group(self, group: str) -> List[str]:
        """Retorna tópicos relevantes para grupo"""
        topic_mapping = {
            ConsumerGroups.TRACTORS: [
                KafkaTopics.COMMANDS.value,
                KafkaTopics.EVENTS.value,
                KafkaTopics.MUTEX_REQUESTS.value,
                KafkaTopics.MUTEX_REPLIES.value,
                KafkaTopics.ELECTION.value,
                KafkaTopics.HEARTBEAT.value,
                KafkaTopics.SILO_PORT.value
            ],
            ConsumerGroups.DRONES: [
                KafkaTopics.COMMANDS.value,
                KafkaTopics.EVENTS.value,
                KafkaTopics.MUTEX_REQUESTS.value,
                KafkaTopics.MUTEX_REPLIES.value,
                KafkaTopics.ELECTION.value,
                KafkaTopics.HEARTBEAT.value,
                KafkaTopics.LANDING_PAD.value
            ],
            ConsumerGroups.WEATHER_STATIONS: [
                KafkaTopics.COMMANDS.value,
                KafkaTopics.EVENTS.value,
                KafkaTopics.ELECTION.value,
                KafkaTopics.HEARTBEAT.value,
                KafkaTopics.METRICS.value
            ],
            ConsumerGroups.PIVOT_SYSTEMS: [
                KafkaTopics.COMMANDS.value,
                KafkaTopics.EVENTS.value,
                KafkaTopics.WATER_TANK.value,
                KafkaTopics.METRICS.value
            ],
            ConsumerGroups.DASHBOARD: [
                KafkaTopics.STATUS.value,
                KafkaTopics.METRICS.value,
                KafkaTopics.EVENTS.value,
                KafkaTopics.CLOCKS.value
            ],
            ConsumerGroups.COORDINATOR: [
                KafkaTopics.STATUS.value,
                KafkaTopics.ELECTION.value,
                KafkaTopics.METRICS.value
            ]
        }

        return topic_mapping.get(group, [KafkaTopics.COMMANDS.value])

    def send_message(self, message: Message):
        """
        Envia mensagem via Kafka
        Interface compatível com MessageRouter da Etapa 4
        """
        try:
            # Determinar tópico baseado na ação/tipo
            topic = self._determine_topic(message)

            # Determinar chave de particionamento
            key = self._determine_key(message)

            # Criar envelope
            envelope = MessageEnvelope(message, key)

            if KAFKA_AVAILABLE and self.producer:
                # Enviar via Kafka
                future = self.producer.send(
                    topic,
                    envelope.to_dict(),
                    key=key
                )

                # Aguardar confirmação (opcional)
                # future.get(timeout=10)

            else:
                # Fallback local
                self._local_message_queue.put(envelope)

            with self.lock:
                self.statistics['messages_sent'] += 1
                self.statistics['last_activity'] = time.time()

            self.logger.debug(f"Mensagem enviada: {message.action} -> {topic}")

        except Exception as e:
            self.logger.error(f"Erro ao enviar mensagem: {e}")
            with self.lock:
                self.statistics['errors'] += 1

    def _determine_topic(self, message: Message) -> str:
        """Determina tópico Kafka baseado na mensagem"""
        action = message.action

        # Mapeamento de ações para tópicos
        if action.startswith('MUTEX_'):
            if 'REQUEST' in action:
                return KafkaTopics.MUTEX_REQUESTS.value
            else:
                return KafkaTopics.MUTEX_REPLIES.value
        elif action.startswith('ELECTION_'):
            return KafkaTopics.ELECTION.value
        elif action == 'HEARTBEAT':
            return KafkaTopics.HEARTBEAT.value
        elif action.startswith('STATUS_'):
            return KafkaTopics.STATUS.value
        elif action.startswith('METRIC_'):
            return KafkaTopics.METRICS.value
        elif message.payload and 'resource' in message.payload:
            resource = message.payload['resource']
            if resource == 'landing_pad':
                return KafkaTopics.LANDING_PAD.value
            elif resource == 'silo_port':
                return KafkaTopics.SILO_PORT.value
            elif resource == 'water_tank':
                return KafkaTopics.WATER_TANK.value

        # Default
        if message.message_type == 'COMMAND':
            return KafkaTopics.COMMANDS.value
        else:
            return KafkaTopics.EVENTS.value

    def _determine_key(self, message: Message) -> str:
        """Determina chave de particionamento"""
        # Usar ID do componente por padrão
        if message.recipient_id:
            return MessageKeys.for_component(message.recipient_id)

        # Para mutex, usar recurso
        if message.payload and 'resource' in message.payload:
            return MessageKeys.for_resource(message.payload['resource'])

        # Para eleição, usar grupo
        if message.action.startswith('ELECTION_'):
            group = message.payload.get('group', 'default')
            return MessageKeys.for_election_group(group)

        return MessageKeys.for_component(message.sender_id)

    def _consume_messages(self, group: str, consumer):
        """Loop de consumo de mensagens Kafka"""
        self.logger.info(f"Iniciando consumidor {group}")

        try:
            while self.running:
                msg_pack = consumer.poll(timeout_ms=1000)

                for topic_partition, messages in msg_pack.items():
                    for kafka_msg in messages:
                        try:
                            # Deserializar envelope
                            envelope = MessageEnvelope.from_dict(kafka_msg.value)

                            # Processar mensagem
                            self._handle_received_message(envelope.message, group)

                            with self.lock:
                                self.statistics['messages_received'] += 1
                                self.statistics['last_activity'] = time.time()

                        except Exception as e:
                            self.logger.error(f"Erro ao processar mensagem: {e}")
                            with self.lock:
                                self.statistics['errors'] += 1

        except Exception as e:
            self.logger.error(f"Erro no consumidor {group}: {e}")
        finally:
            consumer.close()

    def _process_local_messages(self):
        """Processa mensagens no fallback local"""
        while self.running:
            try:
                envelope = self._local_message_queue.get(timeout=1.0)

                # Simular latência de rede
                time.sleep(0.001)

                # Processar mensagem localmente
                self._handle_received_message(envelope.message, "local")

                with self.lock:
                    self.statistics['messages_received'] += 1
                    self.statistics['last_activity'] = time.time()

            except Empty:
                continue
            except Exception as e:
                self.logger.error(f"Erro no processamento local: {e}")

    def _handle_received_message(self, message: Message, source_group: str):
        """Processa mensagem recebida"""
        # Filtrar mensagens próprias
        if message.sender_id == self.component_id:
            return

        # Filtrar por destinatário se especificado
        if message.recipient_id and message.recipient_id != self.component_id:
            return

        action = message.action

        # Executar handlers registrados
        if action in self.message_handlers:
            for handler in self.message_handlers[action]:
                try:
                    handler(message)
                except Exception as e:
                    self.logger.error(f"Erro em handler {action}: {e}")

        # Log da mensagem
        self.logger.debug(f"Mensagem processada: {action} de {message.sender_id}")

    def register_handler(self, action: str, handler: Callable[[Message], None]):
        """Registra handler para ação específica"""
        if action not in self.message_handlers:
            self.message_handlers[action] = []
        self.message_handlers[action].append(handler)

    def unregister_handler(self, action: str, handler: Callable[[Message], None]):
        """Remove handler"""
        if action in self.message_handlers:
            try:
                self.message_handlers[action].remove(handler)
            except ValueError:
                pass

    def stop(self):
        """Para adapter e fecha conexões"""
        if not self.running:
            return

        self.running = False
        self.logger.info("Parando Kafka adapter...")

        # Fechar producer
        if self.producer:
            self.producer.close()

        # Fechar consumers
        for consumer in self.consumers.values():
            consumer.close()

        # Aguardar threads
        for thread in self.consumer_threads:
            thread.join(timeout=5.0)

        self.logger.info("Kafka adapter parado")

    def get_statistics(self) -> Dict:
        """Retorna estatísticas do adapter"""
        with self.lock:
            return self.statistics.copy()

    def flush(self, timeout: float = 5.0):
        """Força envio de mensagens pendentes"""
        if self.producer:
            self.producer.flush(timeout)


# Compatibility layer para algoritmos da Etapa 4
class MessageRouterAdapter:
    """
    Adapter que simula interface do MessageRouter original
    para manter compatibilidade com código da Etapa 4
    """

    def __init__(self, kafka_adapter: KafkaMessageAdapter):
        self.kafka_adapter = kafka_adapter
        self.entities = {}
        self.message_count = 0

    def register_entity(self, entity_id: str, entity):
        """Compatibilidade com MessageRouter original"""
        self.entities[entity_id] = entity

        # Registrar handler genérico para a entidade
        def entity_handler(message: Message):
            if hasattr(entity, 'receive_message'):
                entity.receive_message(message)

        # Registrar para todas as ações que a entidade possa receber
        # (Pode ser refinado para ações específicas)
        common_actions = [
            'TASK_ASSIGNED', 'TASK_COMPLETED', 'STATUS_UPDATE',
            'MUTEX_REQUEST', 'MUTEX_REPLY', 'MUTEX_RELEASE',
            'ELECTION_START', 'ELECTION_OK', 'ELECTION_COORDINATOR',
            'HEARTBEAT', 'LEADER_FAILED'
        ]

        for action in common_actions:
            self.kafka_adapter.register_handler(action, entity_handler)

    def route_message(self, message: Message):
        """Compatibilidade com MessageRouter original"""
        self.kafka_adapter.send_message(message)
        self.message_count += 1

    def get_message_count(self) -> int:
        """Compatibilidade com MessageRouter original"""
        return self.message_count