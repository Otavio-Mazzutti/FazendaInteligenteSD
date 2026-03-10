#!/usr/bin/env python3
"""
🚁 Terminal Interativo do Drone - Etapa 5
Sistema distribuído com algoritmos de coordenação:
- Relógio de Lamport para ordenação de eventos
- Bully Election para eleição de líder da frota
- Comandos condicionais baseados no estado do sistema
"""

import sys
import os
import json
import time
import threading
import uuid
from typing import Dict, List, Optional
from kafka import KafkaProducer, KafkaConsumer
from datetime import datetime
import argparse

# Setup path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

# Importar algoritmos distribuídos
from core.lamport_clock import LamportClock
from core.leader_election import BullyElection, ElectionState

class DroneTerminal:
    """Terminal interativo para operação de Drone com algoritmos distribuídos"""

    def __init__(self, drone_id: str, kafka_servers: List[str]):
        self.drone_id = drone_id
        self.kafka_servers = kafka_servers
        self.running = False
        self.last_weather_data = {}
        self.system_status = {}

        # Lista de todos os drones na frota (para eleição)
        # Para teste com um único drone, usar apenas o drone atual
        # Para produção, isso seria descoberto via service discovery
        self.all_drones = [drone_id]  # Começar apenas com este drone

        print(f"🚁 Frota inicial configurada: {self.all_drones}")
        self.all_drones.sort()  # Manter ordem para algoritmo Bully

        # 1. RELÓGIO DE LAMPORT - para ordenação de eventos
        self.lamport_clock = LamportClock(drone_id)
        print(f"🕰️ Relógio de Lamport inicializado para {drone_id}")

        # 2. BULLY ELECTION - para eleição de líder da frota
        self.election = BullyElection(
            process_id=drone_id,
            all_process_ids=self.all_drones,
            message_sender=self._send_election_message
        )
        print(f"👑 Sistema de eleição Bully inicializado")

        # Estado da eleição
        # Se há apenas um drone na frota, ele é automaticamente o líder
        if len(self.all_drones) == 1:
            self.current_leader = self.drone_id
            print(f"👑 Auto-eleito como líder (única unidade na frota)")
        else:
            self.current_leader = None

        self.last_heartbeat_time = 0
        self.heartbeat_timeout = 15.0  # 15 segundos sem heartbeat = líder falhou

        # Kafka producer para enviar comandos
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        # 3. CONSUMER EXPANDIDO - agora escuta tópicos de algoritmos distribuídos
        self.consumer = KafkaConsumer(
            'plantation.events',
            'plantation.weather',
            'plantation.election',     # ← Mensagens de eleição
            'plantation.heartbeat',    # ← Heartbeats do líder
            'plantation.commands',     # ← Comandos gerais
            bootstrap_servers=kafka_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id=f'drone-terminal-{drone_id}'
        )

        self.consumer_thread = None
        self.heartbeat_monitor_thread = None

    def start(self):
        """Inicia o terminal interativo"""
        print(f"\n{'='*60}")
        print(f"🚁 TERMINAL DO DRONE {self.drone_id}")
        print(f"{'='*60}")
        print(f"📡 Conectado ao Kafka: {', '.join(self.kafka_servers)}")
        print(f"🎯 Comandos disponíveis: 'help' para ver lista")
        print(f"{'='*60}\n")

        # Iniciar consumer em thread separada
        self.running = True
        self.consumer_thread = threading.Thread(target=self._consume_updates, daemon=True)
        self.consumer_thread.start()

        # Loop principal do terminal
        self._terminal_loop()

    def _consume_updates(self):
        """Thread para consumir updates do sistema"""
        try:
            for message in self.consumer:
                if not self.running:
                    break

                data = message.value
                sender_id = data.get('sender_id', '')
                action = data.get('action', '')
                payload = data.get('payload', {})

                # Armazenar dados meteorológicos
                if 'weather' in sender_id and action == 'DADOS_CAPTURADOS':
                    self.last_weather_data[sender_id] = {
                        'temperature': payload.get('temperature', 0),
                        'humidity': payload.get('humidity', 0),
                        'wind_speed': payload.get('wind_speed', 0),
                        'rain': payload.get('rain', False),
                        'timestamp': data.get('timestamp')
                    }

                # Armazenar status do sistema
                if action in ['ZONE_ASSIGNED', 'PATROL_COMPLETE', 'HARVEST_COMPLETE']:
                    zone = payload.get('zone', 'unknown')
                    self.system_status[zone] = {
                        'last_activity': action,
                        'timestamp': data.get('timestamp'),
                        'by': sender_id
                    }

        except Exception as e:
            if self.running:
                print(f"❌ Erro no consumer: {e}")

    def _terminal_loop(self):
        """Loop principal do terminal com suporte a comandos distribuídos"""
        try:
            while self.running:
                try:
                    command = input(f"\n🚁 {self.drone_id}> ").strip().lower()

                    if command in ['quit', 'exit', 'q']:
                        break
                    elif command == 'help':
                        self._show_help()
                    elif command == 'status':
                        self._show_status()
                    elif command.startswith('patrol'):
                        self._handle_patrol_command(command)
                    elif command == 'emergency':
                        self._handle_emergency()
                    elif command == 'land':
                        self._handle_landing_request()
                    elif command == 'weather':
                        self._show_weather()
                    elif command == 'zones':
                        self._show_zones()
                    elif command.startswith('scan'):
                        self._handle_scan_command(command)
                    elif command == 'leader_status':
                        self._show_leader_status()
                    elif command == 'start_election':
                        self._force_election()
                    elif command == 'lamport_time':
                        print(f"⏰ Relógio de Lamport atual: {self.lamport_clock.get_time()}")
                    elif command == 'heartbeat':
                        self._send_heartbeat() if self.current_leader == self.drone_id else print("❌ Apenas o líder pode enviar heartbeats")
                    elif command == 'coordinate_patrol':
                        self._handle_coordinate_patrol()
                    else:
                        print(f"❌ Comando desconhecido: '{command}'. Digite 'help' para ver comandos.")
                except EOFError:
                    print(f"\n❌ Terminal encerrado")
                    break

                except KeyboardInterrupt:
                    break
                except Exception as e:
                    print(f"❌ Erro: {e}")

        finally:
            self.stop()

    def _show_help(self):
        """Mostra comandos disponíveis"""
        print(f"""
🚁 COMANDOS DISPONÍVEIS PARA {self.drone_id}:

📋 INFORMAÇÕES:
  • status          - Mostra status atual do drone
  • weather          - Consulta condições meteorológicas
  • zones            - Mostra status das zonas

🎯 OPERAÇÕES CONDICIONAIS:
  • patrol [zona]    - Patrulha APENAS se não estiver chovendo
  • scan [zona]      - Escaneia zona APENAS se visibilidade boa
  • emergency        - Procedimento de emergência

🛬 CONTROLE:
  • land             - Solicita pouso (se landing pad livre)

👑 ALGORITMOS DISTRIBUÍDOS:
  • leader_status    - Mostra status de liderança atual
  • start_election   - Força eleição de novo líder
  • coordinate_patrol - Coordena patrulhamento da frota (APENAS LÍDER)
  • lamport_time     - Mostra relógio de Lamport atual
  • heartbeat        - Envia heartbeat (apenas líder)

❓ OUTROS:
  • help             - Mostra esta ajuda
  • quit/exit        - Sair do terminal

💡 EXEMPLOS:
  patrol north       - Patrulha zona norte (se tempo permitir)
  scan Zone-A        - Escaneamento da Zone-A
  land               - Solicita permissão para pouso
  start_election     - Inicia processo de eleição Bully
        """)

    def _show_status(self):
        """Mostra status atual"""
        print(f"""
🚁 STATUS DO {self.drone_id}:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📡 Sistema: Conectado ao Kafka
🕐 Horário: {datetime.now().strftime('%H:%M:%S')}
🌍 Dados meteorológicos: {len(self.last_weather_data)} estações
📊 Zonas monitoradas: {len(self.system_status)} zonas

⚡ ÚLTIMA ATIVIDADE:
""")
        if self.system_status:
            for zone, info in list(self.system_status.items())[-3:]:
                timestamp = info['timestamp'][:19] if info['timestamp'] else 'N/A'
                print(f"  • {zone}: {info['last_activity']} por {info['by']} às {timestamp}")
        else:
            print("  • Nenhuma atividade registrada ainda")

    def _show_weather(self):
        """Mostra condições meteorológicas"""
        print(f"""
🌤️  CONDIÇÕES METEOROLÓGICAS ATUAIS:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")
        if not self.last_weather_data:
            print("❌ Nenhum dado meteorológico disponível")
            print("💡 Aguarde dados das estações meteorológicas...")
            return

        for station, data in self.last_weather_data.items():
            rain_status = "🌧️  CHOVENDO" if data.get('rain', False) else "☀️  SEM CHUVA"
            wind_status = "💨 MUITO VENTO" if data.get('wind_speed', 0) > 20 else "🌬️  Vento normal"

            print(f"""
📡 {station}:
  • Temperatura: {data.get('temperature', 0):.1f}°C
  • Umidade: {data.get('humidity', 0)}%
  • Vento: {data.get('wind_speed', 0):.1f} km/h - {wind_status}
  • Chuva: {rain_status}
  • Atualizado: {data.get('timestamp', 'N/A')[:19]}
""")

    def _show_zones(self):
        """Mostra status das zonas"""
        print(f"""
🗺️  STATUS DAS ZONAS:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")
        if not self.system_status:
            print("❌ Nenhuma informação de zona disponível")
            return

        for zone, info in self.system_status.items():
            print(f"📍 {zone}: {info['last_activity']} por {info['by']} às {info['timestamp'][:19]}")

    def _handle_patrol_command(self, command):
        """Executa comando de patrulha com verificação de chuva"""
        parts = command.split()
        zone = parts[1] if len(parts) > 1 else "Zone-Default"

        print(f"\n🎯 Solicitação de patrulha para: {zone}")
        print("🌧️  Verificando condições meteorológicas...")

        # Verificar se está chovendo
        rain_detected = False
        for station, data in self.last_weather_data.items():
            if data.get('rain', False):
                rain_detected = True
                print(f"❌ OPERAÇÃO CANCELADA: {station} reporta chuva!")
                print("☔ Drone não pode operar com chuva por segurança")
                return

        if not self.last_weather_data:
            print("⚠️  Sem dados meteorológicos - Assumindo condições seguras")

        # Verificar vento
        high_wind = False
        for station, data in self.last_weather_data.items():
            wind_speed = data.get('wind_speed', 0)
            if wind_speed > 25:
                high_wind = True
                print(f"⚠️  ALERTA: {station} reporta vento forte ({wind_speed:.1f} km/h)")

        if high_wind:
            confirm = input("🌪️  Vento forte detectado. Continuar? (s/N): ").strip().lower()
            if confirm not in ['s', 'sim', 'y', 'yes']:
                print("✋ Operação cancelada pelo operador")
                return

        # Enviar comando de patrulha
        print("✅ Condições meteorológicas adequadas!")
        print(f"🚁 Iniciando patrulha da {zone}...")

        msg = {
            'message_type': 'COMMAND',
            'sender_id': self.drone_id,
            'action': 'START_PATROL',
            'payload': {
                'zone': zone,
                'weather_check': True,
                'conditions': 'safe'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.commands', msg)
        self.producer.flush()
        print(f"📡 Comando enviado via Kafka!")

    def _handle_scan_command(self, command):
        """Executa comando de escaneamento com verificação de visibilidade"""
        parts = command.split()
        zone = parts[1] if len(parts) > 1 else "Zone-Default"

        print(f"\n📸 Solicitação de escaneamento para: {zone}")
        print("👁️  Verificando condições de visibilidade...")

        # Verificar condições de visibilidade
        visibility_ok = True
        for station, data in self.last_weather_data.items():
            humidity = data.get('humidity', 0)
            rain = data.get('rain', False)

            if rain:
                print(f"❌ Visibilidade comprometida: {station} reporta chuva")
                visibility_ok = False
            elif humidity > 85:
                print(f"⚠️  Alta umidade em {station}: {humidity}% (névoa possível)")

        if not visibility_ok:
            print("☔ Escaneamento cancelado - condições inadequadas")
            return

        print("✅ Condições de visibilidade adequadas!")
        print(f"📸 Iniciando escaneamento da {zone}...")

        msg = {
            'message_type': 'COMMAND',
            'sender_id': self.drone_id,
            'action': 'START_SCAN',
            'payload': {
                'zone': zone,
                'visibility_check': True,
                'scan_type': 'detailed'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.commands', msg)
        self.producer.flush()
        print(f"📡 Comando de escaneamento enviado!")

    def _handle_emergency(self):
        """Procedimento de emergência com coordenação de liderança"""
        print(f"""
🚨 PROCEDIMENTO DE EMERGÊNCIA ATIVADO!
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")

        # Incrementar relógio de Lamport para evento de emergência
        lamport_time = self.lamport_clock.tick()

        # Verificar se é o líder da frota
        is_leader = self.current_leader == self.drone_id

        if is_leader:
            print("👑 Como LÍDER da frota:")
            print("🎯 Coordenando emergência de toda a frota...")
            print("📡 Notificando todos os drones...")
            print("🛬 Priorizando área de pouso...")

            # Líder coordena emergência de toda a frota
            msg = {
                'message_type': 'EMERGENCY_COORDINATION',
                'sender_id': self.drone_id,
                'action': 'FLEET_EMERGENCY_PROTOCOL',
                'payload': {
                    'emergency_type': 'fleet_coordination',
                    'priority': 'CRITICAL',
                    'coordinator': self.drone_id,
                    'requires_immediate_landing': True,
                    'affected_zone': 'ALL_ZONES'
                },
                'timestamp': datetime.now().isoformat(),
                'lamport_timestamp': lamport_time
            }

            # Enviar para tópico de comandos (alta prioridade)
            self.producer.send('plantation.commands', msg)

        else:
            leader_status = f"({self.current_leader})" if self.current_leader else "(desconhecido)"
            print(f"👤 Como SEGUIDOR - Líder atual: {leader_status}")
            print("🎯 Enviando sinal de emergência local...")
            print("📡 Aguardando coordenação do líder...")

            # Seguidor envia emergência local
            msg = {
                'message_type': 'EVENT',
                'sender_id': self.drone_id,
                'action': 'INDIVIDUAL_EMERGENCY',
                'payload': {
                    'emergency_type': 'individual_incident',
                    'priority': 'CRITICAL',
                    'requires_immediate_landing': True,
                    'leader_notification': True
                },
                'timestamp': datetime.now().isoformat(),
                'lamport_timestamp': lamport_time
            }

            # Enviar para tópico de eventos
            self.producer.send('plantation.events', msg)

        self.producer.flush()
        print("🚨 Sinal de emergência transmitido!")
        print(f"⏰ Timestamp Lamport: {lamport_time}")

    def _handle_landing_request(self):
        """Solicita permissão para pouso"""
        print(f"\n🛬 Solicitando permissão para pouso...")
        print("🔍 Verificando disponibilidade do landing pad...")

        # Simular verificação (em sistema real, consultaria status via Kafka)
        msg = {
            'message_type': 'COMMAND',
            'sender_id': self.drone_id,
            'action': 'REQUEST_LANDING',
            'payload': {
                'battery_level': 'medium',
                'priority': 'normal',
                'reason': 'user_request'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.commands', msg)
        self.producer.flush()

        print("📡 Solicitação enviada!")
        print("⏳ Aguarde resposta do sistema de controle de tráfego...")

    def _show_leader_status(self):
        """Mostra status de liderança atual"""
        election_status = self.election.get_state().name if hasattr(self.election, 'get_state') else "UNKNOWN"

        print(f"""
👑 STATUS DE LIDERANÇA:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🎯 Drone: {self.drone_id}
👑 Líder atual: {self.current_leader if self.current_leader else 'Nenhum'}
🟢 Status: {'LÍDER' if self.current_leader == self.drone_id else 'SEGUIDOR'}
⚡ Estado da eleição: {election_status}
🕐 Último heartbeat: {time.time() - self.last_heartbeat_time:.1f}s atrás
👥 Frota: {', '.join(self.all_drones)}
""")

    def _force_election(self):
        """Força uma nova eleição"""
        print("📢 Iniciando processo de eleição Bully...")
        lamport_time = self.lamport_clock.tick()

        try:
            self.election.start_election()
            print("✅ Eleição iniciada com sucesso!")
            print(f"⏰ Timestamp Lamport: {lamport_time}")
        except Exception as e:
            print(f"❌ Erro ao iniciar eleição: {e}")

    def _send_heartbeat(self):
        """Envia heartbeat como líder"""
        if self.current_leader == self.drone_id:
            lamport_time = self.lamport_clock.tick()

            msg = {
                'message_type': 'LEADER_HEARTBEAT',
                'sender_id': self.drone_id,
                'action': 'HEARTBEAT',
                'payload': {
                    'leader_id': self.drone_id,
                    'election_term': getattr(self.election, 'term', 0)
                },
                'timestamp': datetime.now().isoformat(),
                'lamport_timestamp': lamport_time
            }

            self.producer.send('plantation.heartbeat', msg)
            self.producer.flush()
            print(f"❤️ Heartbeat enviado (Lamport: {lamport_time})")
        else:
            print("❌ Apenas o líder pode enviar heartbeats")

    def _send_election_message(self, message_type: str, target_process: str = None, **kwargs):
        """Callback para enviar mensagens de eleição via Kafka"""
        lamport_time = self.lamport_clock.tick()

        msg = {
            'message_type': 'ELECTION',
            'sender_id': self.drone_id,
            'action': message_type,
            'payload': {
                'target_process': target_process,
                'election_data': kwargs
            },
            'timestamp': datetime.now().isoformat(),
            'lamport_timestamp': lamport_time
        }

        self.producer.send('plantation.election', msg)
        self.producer.flush()
        print(f"🗳️ Mensagem de eleição enviada: {message_type} -> {target_process if target_process else 'ALL'}")

    def _monitor_leader_heartbeat(self):
        """Thread de monitoramento do heartbeat do líder"""
        while self.running:
            time.sleep(5)  # Verificar a cada 5 segundos

            if self.current_leader and self.current_leader != self.drone_id:
                # Se há um líder e não sou eu, verificar heartbeat
                time_since_heartbeat = time.time() - self.last_heartbeat_time

                if time_since_heartbeat > self.heartbeat_timeout:
                    print(f"⚠️ Líder {self.current_leader} não responde há {time_since_heartbeat:.1f}s")
                    print("🔄 Iniciando nova eleição...")

                    # Resetar líder atual
                    self.current_leader = None

                    # Iniciar nova eleição
                    try:
                        self.election.start_election()
                    except Exception as e:
                        print(f"❌ Erro ao iniciar eleição: {e}")

    def _handle_coordinate_patrol(self):
        """Coordena patrulhamento da frota - APENAS LÍDER"""
        # Verificar se é o líder
        if self.current_leader != self.drone_id:
            leader_name = self.current_leader if self.current_leader else "Desconhecido"
            print(f"❌ ACESSO NEGADO!")
            print(f"👑 Apenas o líder da frota pode coordenar patrulhamento")
            print(f"📍 Líder atual: {leader_name}")
            print("💡 Use 'start_election' se quiser disputar a liderança")
            return

        print(f"\n👑 COORDENAÇÃO DE PATRULHAMENTO - LÍDER {self.drone_id}")
        print("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

        # Incrementar relógio de Lamport para ordenação de eventos
        lamport_time = self.lamport_clock.tick()

        # Definir zonas de patrulhamento
        zones = [
            {"name": "Zone-North", "priority": "alta", "risk": "baixo"},
            {"name": "Zone-South", "priority": "média", "risk": "médio"},
            {"name": "Zone-East", "priority": "alta", "risk": "alto"},
            {"name": "Zone-West", "priority": "baixa", "risk": "baixo"}
        ]

        print(f"🎯 Distribuindo {len(zones)} zonas entre {len(self.all_drones)} drone(s):")

        # Simular distribuição de zonas
        assignments = {}
        for i, zone in enumerate(zones):
            # Atribuir zonas aos drones da frota (round-robin)
            drone_index = i % len(self.all_drones)
            assigned_drone = self.all_drones[drone_index]
            assignments[assigned_drone] = zone

            status_emoji = "🔴" if zone["risk"] == "alto" else "🟡" if zone["risk"] == "médio" else "🟢"
            print(f"  📍 {zone['name']} → 🚁 {assigned_drone} {status_emoji} (Prioridade: {zone['priority']})")

        # Verificar condições meteorológicas antes de enviar ordens
        weather_ok = not self.last_weather_data.get('rain', False)
        if weather_ok:
            print(f"\n✅ Condições meteorológicas adequadas para patrulhamento")
        else:
            print(f"\n⚠️ ATENÇÃO: Chuva detectada - ajustando missões")

        # Enviar comandos para todos os drones da frota
        for drone_id, zone_info in assignments.items():
            if drone_id == self.drone_id:
                # Para si mesmo
                print(f"\n🎯 AUTO-ATRIBUIÇÃO:")
                print(f"   📍 Zona: {zone_info['name']}")
                print(f"   ⚡ Prioridade: {zone_info['priority']}")
                print(f"   🎲 Risco: {zone_info['risk']}")
            else:
                # Para outros drones (via Kafka)
                command_msg = {
                    'message_type': 'COMMAND',
                    'sender_id': self.drone_id,
                    'action': 'PATROL_ASSIGNMENT',
                    'target_drone': drone_id,
                    'payload': {
                        'zone': zone_info['name'],
                        'priority': zone_info['priority'],
                        'risk_level': zone_info['risk'],
                        'weather_safe': weather_ok,
                        'leader_id': self.drone_id
                    },
                    'timestamp': datetime.now().isoformat(),
                    'lamport_timestamp': lamport_time
                }

                # Enviar comando via Kafka
                self.producer.send('plantation.commands', command_msg)
                print(f"\n📡 Comando enviado para {drone_id}:")
                print(f"   📍 Zona: {zone_info['name']}")
                print(f"   📨 Via: plantation.commands")

        # Enviar notificação geral de coordenação
        coordination_msg = {
            'message_type': 'EVENT',
            'sender_id': self.drone_id,
            'action': 'PATROL_COORDINATION_STARTED',
            'payload': {
                'leader_id': self.drone_id,
                'zones_count': len(zones),
                'drones_count': len(self.all_drones),
                'weather_conditions': 'suitable' if weather_ok else 'challenging',
                'assignments': assignments
            },
            'timestamp': datetime.now().isoformat(),
            'lamport_timestamp': lamport_time
        }

        self.producer.send('plantation.events', coordination_msg)
        self.producer.flush()

        print(f"\n✅ COORDENAÇÃO CONCLUÍDA!")
        print(f"👑 Líder: {self.drone_id}")
        print(f"🚁 Drones coordenados: {len(self.all_drones)}")
        print(f"📍 Zonas distribuídas: {len(zones)}")
        print(f"⏰ Timestamp Lamport: {lamport_time}")
        print(f"📡 Eventos enviados via Kafka para dashboard")

    def stop(self):
        """Para o terminal e algoritmos distribuídos"""
        print(f"\n🛑 Encerrando terminal do {self.drone_id}...")
        self.running = False

        # Parar threads de monitoramento
        if self.consumer_thread:
            self.consumer_thread.join(timeout=2)
        if self.heartbeat_monitor_thread:
            self.heartbeat_monitor_thread.join(timeout=2)

        # Enviar mensagem de saída se for líder
        if self.current_leader == self.drone_id:
            lamport_time = self.lamport_clock.tick()
            msg = {
                'message_type': 'LEADER_EXIT',
                'sender_id': self.drone_id,
                'action': 'LEADER_LEAVING',
                'payload': {'reason': 'terminal_shutdown'},
                'timestamp': datetime.now().isoformat(),
                'lamport_timestamp': lamport_time
            }
            self.producer.send('plantation.election', msg)
            self.producer.flush()
            print("👑 Notificação de saída de líder enviada")

        self.producer.close()
        print("✅ Terminal encerrado com sucesso!")

def main():
    parser = argparse.ArgumentParser(description='Terminal Interativo do Drone')
    parser.add_argument('--id', default='drone-01', help='ID do drone')
    parser.add_argument('--kafka-server', default='localhost:9092', help='Servidor Kafka')

    args = parser.parse_args()

    terminal = DroneTerminal(args.id, [args.kafka_server])

    try:
        terminal.start()
    except KeyboardInterrupt:
        print("\n🛑 Interrompido pelo usuário")
    finally:
        terminal.stop()

if __name__ == '__main__':
    main()