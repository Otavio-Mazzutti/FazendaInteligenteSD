#!/usr/bin/env python3
"""
🚜 Terminal Interativo do Trator - Etapa 5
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

class TractorTerminal:
    """Terminal interativo para operação de Trator com comandos condicionais"""

    def __init__(self, tractor_id: str, kafka_servers: List[str]):
        self.tractor_id = tractor_id
        self.kafka_servers = kafka_servers
        self.running = False
        self.soil_conditions = {}
        self.weather_data = {}
        self.silo_status = {"available": True, "last_used_by": None}
        self.zone_status = {}

        # Kafka producer para enviar comandos
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        # Consumer para receber updates do sistema
        self.consumer = KafkaConsumer(
            'plantation.events',
            'plantation.commands',
            'plantation.weather',
            bootstrap_servers=kafka_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id=f'tractor-terminal-{tractor_id}'
        )

        self.consumer_thread = None

    def start(self):
        """Inicia o terminal interativo"""
        print(f"\n{'='*60}")
        print(f"🚜 TERMINAL DO TRATOR {self.tractor_id}")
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
                    location = payload.get('location', sender_id)
                    self.weather_data[location] = {
                        'temperature': payload.get('temperature', 0),
                        'humidity': payload.get('humidity', 0),
                        'rain': payload.get('rain', False),
                        'soil_moisture': payload.get('soil_moisture', 50),
                        'timestamp': data.get('timestamp')
                    }

                # Status do silo
                elif action in ['MUTEX_REQUEST', 'GRANT_SILO', 'RELEASE_SILO']:
                    if payload.get('resource') == 'silo-port':
                        if action == 'GRANT_SILO':
                            self.silo_status = {"available": False, "last_used_by": sender_id}
                        elif action == 'RELEASE_SILO':
                            self.silo_status = {"available": True, "last_used_by": sender_id}

                # Status das zonas
                elif action in ['HARVEST_COMPLETE', 'ZONE_ASSIGNED', 'PLANT_COMPLETE']:
                    zone = payload.get('zone', 'unknown')
                    self.zone_status[zone] = {
                        'status': action,
                        'by': sender_id,
                        'timestamp': data.get('timestamp'),
                        'harvest_kg': payload.get('harvest_kg', 0) if 'HARVEST' in action else 0
                    }

        except Exception as e:
            if self.running:
                print(f"❌ Erro no consumer: {e}")

    def _terminal_loop(self):
        """Loop principal do terminal"""
        try:
            while self.running:
                try:
                    command = input(f"\n🚜 {self.tractor_id}> ").strip().lower()

                    if command in ['quit', 'exit', 'q']:
                        break
                    elif command == 'help':
                        self._show_help()
                    elif command == 'status':
                        self._show_status()
                    elif command.startswith('plant'):
                        self._handle_plant_command(command)
                    elif command.startswith('harvest'):
                        self._handle_harvest_command(command)
                    elif command == 'silo':
                        self._handle_silo_request()
                    elif command == 'weather':
                        self._show_weather()
                    elif command == 'zones':
                        self._show_zones()
                    elif command.startswith('fuel'):
                        self._handle_fuel_check()
                    elif command == 'maintenance':
                        self._handle_maintenance()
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
🚜 COMANDOS DISPONÍVEIS PARA {self.tractor_id}:

📋 INFORMAÇÕES:
  • status          - Mostra status atual do trator
  • weather          - Consulta condições meteorológicas e solo
  • zones            - Mostra status das zonas
  • fuel             - Verifica nível de combustível

🌾 OPERAÇÕES CONDICIONAIS:
  • plant [zona]     - Plantio APENAS se solo adequado
  • harvest [zona]   - Colheita APENAS se não estiver chovendo
  • silo             - Acesso ao silo APENAS se disponível

🔧 MANUTENÇÃO:
  • maintenance      - Verificações de manutenção

❓ OUTROS:
  • help             - Mostra esta ajuda
  • quit/exit        - Sair do terminal

💡 EXEMPLOS:
  plant Zone-A       - Plantio em Zone-A (se solo permitir)
  harvest Zone-B     - Colheita em Zone-B (se clima permitir)
  silo               - Acesso ao silo (se disponível)
        """)

    def _show_status(self):
        """Mostra status atual"""
        print(f"""
🚜 STATUS DO {self.tractor_id}:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📡 Sistema: Conectado ao Kafka
🕐 Horário: {datetime.now().strftime('%H:%M:%S')}
🌍 Dados meteorológicos: {len(self.weather_data)} estações
🏭 Silo: {"🟢 Disponível" if self.silo_status["available"] else "🔴 Ocupado"}
📊 Zonas monitoradas: {len(self.zone_status)} zonas

⚡ ÚLTIMA ATIVIDADE POR ZONA:
""")
        if self.zone_status:
            for zone, info in list(self.zone_status.items())[-3:]:
                timestamp = info['timestamp'][:19] if info['timestamp'] else 'N/A'
                harvest_info = f" ({info['harvest_kg']:.1f}kg)" if info['harvest_kg'] > 0 else ""
                print(f"  • {zone}: {info['status']} por {info['by']} às {timestamp}{harvest_info}")
        else:
            print("  • Nenhuma atividade registrada ainda")

    def _show_weather(self):
        """Mostra condições meteorológicas e do solo"""
        print(f"""
🌤️  CONDIÇÕES METEOROLÓGICAS E SOLO:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")
        if not self.weather_data:
            print("❌ Nenhum dado meteorológico disponível")
            print("💡 Aguarde dados das estações meteorológicas...")
            return

        for location, data in self.weather_data.items():
            rain_status = "🌧️  CHOVENDO" if data.get('rain', False) else "☀️  SEM CHUVA"
            soil_moisture = data.get('soil_moisture', 50)
            soil_status = self._get_soil_status(soil_moisture)

            print(f"""
📡 {location}:
  • Temperatura: {data.get('temperature', 0):.1f}°C
  • Umidade do ar: {data.get('humidity', 0)}%
  • Chuva: {rain_status}
  • Umidade do solo: {soil_moisture}% - {soil_status}
  • Atualizado: {data.get('timestamp', 'N/A')[:19]}
""")

    def _get_soil_status(self, moisture):
        """Determina status do solo baseado na umidade"""
        if moisture < 20:
            return "🟤 MUITO SECO"
        elif moisture < 40:
            return "🟫 SECO"
        elif moisture < 70:
            return "🟢 IDEAL"
        else:
            return "🔵 ENCHARCADO"

    def _show_zones(self):
        """Mostra status das zonas"""
        print(f"""
🗺️  STATUS DAS ZONAS AGRÍCOLAS:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")
        if not self.zone_status:
            print("❌ Nenhuma informação de zona disponível")
            return

        for zone, info in self.zone_status.items():
            harvest_info = f" - {info['harvest_kg']:.1f}kg colhidos" if info['harvest_kg'] > 0 else ""
            print(f"📍 {zone}: {info['status']} por {info['by']} às {info['timestamp'][:19]}{harvest_info}")

    def _handle_plant_command(self, command):
        """Executa comando de plantio com verificação de solo"""
        parts = command.split()
        zone = parts[1] if len(parts) > 1 else "Zone-Default"

        print(f"\n🌱 Solicitação de plantio para: {zone}")
        print("🌱 Verificando condições do solo...")

        # Verificar condições do solo
        suitable_for_planting = True
        soil_issues = []

        for location, data in self.weather_data.items():
            soil_moisture = data.get('soil_moisture', 50)
            rain = data.get('rain', False)
            temperature = data.get('temperature', 25)

            if rain:
                soil_issues.append(f"❌ {location}: Solo muito úmido devido à chuva")
                suitable_for_planting = False
            elif soil_moisture > 80:
                soil_issues.append(f"❌ {location}: Solo encharcado ({soil_moisture}%)")
                suitable_for_planting = False
            elif soil_moisture < 15:
                soil_issues.append(f"⚠️  {location}: Solo muito seco ({soil_moisture}%) - necessário irrigação")
            elif temperature < 10:
                soil_issues.append(f"❄️  {location}: Temperatura baixa ({temperature}°C)")
                suitable_for_planting = False

        if soil_issues:
            print("\n🚨 CONDIÇÕES DO SOLO:")
            for issue in soil_issues:
                print(f"  {issue}")

        if not suitable_for_planting:
            print("\n❌ OPERAÇÃO CANCELADA: Condições inadequadas para plantio")
            return

        if not self.weather_data:
            print("⚠️  Sem dados de solo - Assumindo condições adequadas")

        print("✅ Condições do solo adequadas para plantio!")
        print(f"🌱 Iniciando plantio na {zone}...")

        msg = {
            'message_type': 'COMMAND',
            'sender_id': self.tractor_id,
            'action': 'START_PLANTING',
            'payload': {
                'zone': zone,
                'soil_check': True,
                'conditions': 'suitable'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.commands', msg)
        self.producer.flush()
        print(f"📡 Comando de plantio enviado via Kafka!")

    def _handle_harvest_command(self, command):
        """Executa comando de colheita com verificação climática"""
        parts = command.split()
        zone = parts[1] if len(parts) > 1 else "Zone-Default"

        print(f"\n🌾 Solicitação de colheita para: {zone}")
        print("🌧️  Verificando condições climáticas...")

        # Verificar se pode colher (não pode estar chovendo)
        rain_detected = False
        for location, data in self.weather_data.items():
            if data.get('rain', False):
                rain_detected = True
                print(f"❌ OPERAÇÃO CANCELADA: {location} reporta chuva!")
                print("☔ Colheita não pode ser realizada com chuva")
                return

        if not rain_detected and self.weather_data:
            print("✅ Condições climáticas adequadas para colheita!")

        # Verificar se zona está pronta para colheita
        zone_info = self.zone_status.get(zone)
        if zone_info and 'PLANT' in zone_info['status']:
            print(f"✅ Zona {zone} tem cultivo pronto para colheita")
        else:
            confirm = input(f"⚠️  Zona {zone} pode não estar pronta. Continuar? (s/N): ").strip().lower()
            if confirm not in ['s', 'sim', 'y', 'yes']:
                print("✋ Operação cancelada pelo operador")
                return

        print(f"🌾 Iniciando colheita na {zone}...")

        msg = {
            'message_type': 'COMMAND',
            'sender_id': self.tractor_id,
            'action': 'START_HARVEST',
            'payload': {
                'zone': zone,
                'weather_check': True,
                'estimated_yield': '120-150kg'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.commands', msg)
        self.producer.flush()
        print(f"📡 Comando de colheita enviado!")

    def _handle_silo_request(self):
        """Solicita acesso ao silo com verificação de disponibilidade"""
        print(f"\n🏭 Solicitando acesso ao silo...")
        print("🔍 Verificando disponibilidade...")

        if not self.silo_status["available"]:
            print(f"❌ ACESSO NEGADO: Silo ocupado por {self.silo_status['last_used_by']}")
            print("⏳ Aguarde liberação ou tente novamente mais tarde")
            return

        print("✅ Silo disponível!")
        print("🚚 Solicitando acesso exclusivo...")

        msg = {
            'message_type': 'COMMAND',
            'sender_id': self.tractor_id,
            'action': 'REQUEST_SILO',
            'payload': {
                'resource': 'silo-port',
                'priority': 'normal',
                'estimated_duration': '10 minutos'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.commands', msg)
        self.producer.flush()

        print("📡 Solicitação enviada!")
        print("🔄 Aguarde confirmação do sistema de exclusão mútua...")

    def _handle_fuel_check(self):
        """Verifica nível de combustível (simulado)"""
        import random
        fuel_level = random.randint(20, 100)

        print(f"""
⛽ NÍVEL DE COMBUSTÍVEL:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🚜 {self.tractor_id}: {fuel_level}%

{'🟢 Nível adequado' if fuel_level > 50 else '🟡 Nível baixo' if fuel_level > 20 else '🔴 Nível crítico - necessário abastecimento'}
""")

        if fuel_level < 30:
            print("⚠️  Recomendado abastecimento antes de operações longas")

    def _handle_maintenance(self):
        """Verificações de manutenção"""
        print(f"""
🔧 VERIFICAÇÕES DE MANUTENÇÃO:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🚜 {self.tractor_id}:
  ✅ Sistema hidráulico: OK
  ✅ Óleo do motor: OK
  ✅ Pneus: OK
  ✅ Sistema elétrico: OK

🕐 Próxima manutenção: Em 50 horas de operação
""")

        msg = {
            'message_type': 'EVENT',
            'sender_id': self.tractor_id,
            'action': 'MAINTENANCE_CHECK',
            'payload': {
                'status': 'all_systems_ok',
                'next_maintenance': '50 hours'
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.events', msg)
        self.producer.flush()
        print("📡 Relatório de manutenção enviado!")

    def stop(self):
        """Para o terminal"""
        print(f"\n🛑 Encerrando terminal do {self.tractor_id}...")
        self.running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=1)
        self.producer.close()
        print("✅ Terminal encerrado com sucesso!")

def main():
    parser = argparse.ArgumentParser(description='Terminal Interativo do Trator')
    parser.add_argument('--id', default='tractor-01', help='ID do trator')
    parser.add_argument('--kafka-server', default='localhost:9092', help='Servidor Kafka')

    args = parser.parse_args()

    terminal = TractorTerminal(args.id, [args.kafka_server])

    try:
        terminal.start()
    except KeyboardInterrupt:
        print("\n🛑 Interrompido pelo usuário")
    finally:
        terminal.stop()

if __name__ == '__main__':
    main()