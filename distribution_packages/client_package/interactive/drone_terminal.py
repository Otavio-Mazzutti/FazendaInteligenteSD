#!/usr/bin/env python3
"""
🚁 Terminal Interativo do Drone - Etapa 5
Sistema de comandos condicionais com consultas ao sistema distribuído
"""

import sys
import os
import json
import time
import threading
from typing import Dict, List
from kafka import KafkaProducer, KafkaConsumer
from datetime import datetime
import argparse

# Setup path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

class DroneTerminal:
    """Terminal interativo para operação de Drone com comandos condicionais"""

    def __init__(self, drone_id: str, kafka_servers: List[str]):
        self.drone_id = drone_id
        self.kafka_servers = kafka_servers
        self.running = False
        self.last_weather_data = {}
        self.system_status = {}

        # Kafka producer para enviar comandos
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        # Consumer para receber updates do sistema
        self.consumer = KafkaConsumer(
            'plantation.events',
            'plantation.weather',
            bootstrap_servers=kafka_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id=f'drone-terminal-{drone_id}'
        )

        self.consumer_thread = None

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
        """Loop principal do terminal"""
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
                    else:
                        print(f"❌ Comando desconhecido: '{command}'. Digite 'help' para ver comandos.")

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

❓ OUTROS:
  • help             - Mostra esta ajuda
  • quit/exit        - Sair do terminal

💡 EXEMPLOS:
  patrol north       - Patrulha zona norte (se tempo permitir)
  scan Zone-A        - Escaneamento da Zone-A
  land               - Solicita permissão para pouso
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
        """Procedimento de emergência"""
        print(f"""
🚨 PROCEDIMENTO DE EMERGÊNCIA ATIVADO!
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🎯 Enviando sinal de emergência...
🛬 Solicitando pouso imediato...
📡 Notificando central de controle...
""")

        msg = {
            'message_type': 'EVENT',
            'sender_id': self.drone_id,
            'action': 'EMERGENCY',
            'payload': {
                'emergency_type': 'user_initiated',
                'priority': 'CRITICAL',
                'requires_immediate_landing': True
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.events', msg)
        self.producer.flush()
        print("🚨 Sinal de emergência transmitido!")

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

    def stop(self):
        """Para o terminal"""
        print(f"\n🛑 Encerrando terminal do {self.drone_id}...")
        self.running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=1)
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