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

# Importar algoritmos distribuídos
from core.lamport_clock import LamportClock
from core.mutual_exclusion import RicartAgrawalaMutex, MutexState

class TractorTerminal:
    """Terminal interativo para operação de Trator com comandos condicionais"""

    def __init__(self, tractor_id: str, kafka_servers: List[str]):
        self.tractor_id = tractor_id
        self.kafka_servers = kafka_servers
        self.running = False
        self.soil_conditions = {}
        self.weather_data = {}
        self.zone_status = {}

        # Lista de todos os tratores na frota (para exclusão mútua)
        # Para teste com um único trator, usar apenas o trator atual
        # Para produção, isso seria descoberto via service discovery ou configuração
        self.all_tractors = [tractor_id]  # Começar apenas com este trator

        print(f"🚜 Frota inicial configurada: {self.all_tractors}")
        self.all_tractors.sort()  # Manter ordem para algoritmos

        # 1. RELÓGIO DE LAMPORT - para ordenação de eventos
        self.lamport_clock = LamportClock(tractor_id)
        print(f"🕰️ Relógio de Lamport inicializado para {tractor_id}")

        # 2. EXCLUSÃO MÚTUA (Ricart-Agrawala) - para acesso ao silo
        self.mutex = RicartAgrawalaMutex(
            process_id=tractor_id,
            all_process_ids=self.all_tractors,
            lamport_clock=self.lamport_clock,
            message_sender=self._send_mutex_message,
            resource_name="silo-port"
        )
        print(f"🔒 Sistema de exclusão mútua Ricart-Agrawala inicializado")

        # Kafka producer para enviar comandos
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        # 3. CONSUMER EXPANDIDO - agora escuta tópicos de algoritmos distribuídos
        self.consumer = KafkaConsumer(
            'plantation.events',
            'plantation.commands',
            'plantation.weather',
            'plantation.mutex',        # ← Mensagens de exclusão mútua
            'plantation.mutex.reply',  # ← Respostas de outros tratores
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

                # ALGORITMOS DISTRIBUÍDOS - processar mensagens de exclusão mútua
                elif action in ['MUTEX_REQUEST', 'MUTEX_REPLY', 'MUTEX_RELEASE']:
                    self._handle_mutex_messages(data)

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
                    elif command == 'mutex_status':
                        self._show_mutex_status()
                    elif command == 'lamport_time':
                        print(f"⏰ Relógio de Lamport atual: {self.lamport_clock.get_time()}")
                    elif command == 'force_release':
                        self._force_release_mutex()
                    elif command == 'fleet_status':
                        self._show_fleet_status()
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
                except EOFError:
                    print("🛑 EOF detectado - encerrando terminal")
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
  • silo             - Acesso ao silo (Ricart-Agrawala distribuído)

🔒 ALGORITMOS DISTRIBUÍDOS:
  • mutex_status     - Status atual da exclusão mútua
  • lamport_time     - Mostra relógio de Lamport atual
  • fleet_status     - Status da frota de tratores
  • force_release    - Força liberação do mutex (emergência)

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
🔒 Mutex (Silo): {self.mutex.get_state().name}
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
            try:
                confirm = input(f"⚠️  Zona {zone} pode não estar pronta. Continuar? (s/N): ").strip().lower()
                if confirm not in ['s', 'sim', 'y', 'yes']:
                    print("✋ Operação cancelada pelo operador")
                    return
            except (EOFError, KeyboardInterrupt):
                print("\n✋ Operação cancelada")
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
        """Solicita acesso ao silo usando algoritmo Ricart-Agrawala distribuído"""
        print(f"\n🏭 SOLICITAÇÃO DE ACESSO AO SILO (Ricart-Agrawala)")
        print("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

        # Incrementar relógio de Lamport para evento de solicitação
        lamport_time = self.lamport_clock.tick()
        print(f"⏰ Timestamp Lamport: {lamport_time}")

        # Verificar estado atual do mutex
        current_state = self.mutex.get_state()
        print(f"🔒 Estado atual do mutex: {current_state.name}")

        if current_state == MutexState.HELD:
            print("✅ JÁ TENHO ACESSO AO SILO!")
            print("🏭 Executando operações no silo...")
            self._simulate_silo_operation()
            return

        elif current_state == MutexState.WANTED:
            print("⏳ JÁ AGUARDANDO ACESSO AO SILO!")
            print("🔄 Use 'mutex_status' para monitorar progresso...")
            return

        # Solicitar acesso exclusivo usando Ricart-Agrawala
        print("📡 Enviando REQUEST para todos os tratores da frota...")
        print(f"👥 Frota: {', '.join(self.all_tractors)}")

        try:
            # Usar o algoritmo Ricart-Agrawala
            success = self.mutex.request_cs()

            if success:
                print("\n✅ ACESSO CONCEDIDO!")
                print("🏭 Entrando no silo...")
                self._simulate_silo_operation()

                # Liberar automaticamente após operação
                print("🔄 Liberando acesso...")
                self.mutex.release_cs()
                print("✅ Silo liberado para outros tratores!")

            else:
                print("\n❌ ACESSO NEGADO!")
                print("⏳ Outro trator tem prioridade (timestamp menor)")
                print("🔄 Use 'mutex_status' para monitorar quando ficará disponível")

        except Exception as e:
            print(f"❌ Erro no algoritmo de exclusão mútua: {e}")
            print("🔧 Verifique conectividade com outros tratores")

    def _simulate_silo_operation(self):
        """Simula operação no silo"""
        import time
        print("\n🚚 OPERAÇÃO NO SILO EM ANDAMENTO...")
        print("📦 Descarregando grãos...")
        time.sleep(2)  # Simular operação
        print("📊 Registrando produção...")
        print("✅ Operação no silo concluída!")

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

    def _handle_mutex_messages(self, data):
        """Processa mensagens de exclusão mútua Ricart-Agrawala"""
        sender_id = data.get('sender_id', '')
        action = data.get('action', '')
        payload = data.get('payload', {})
        lamport_timestamp = data.get('lamport_timestamp', 0)

        # Atualizar relógio de Lamport com timestamp da mensagem
        self.lamport_clock.receive_event(lamport_timestamp, action, sender_id)

        if action == 'MUTEX_REQUEST':
            # Processar solicitação de outros tratores
            # Converter dicionário em objeto com atributos
            from types import SimpleNamespace
            msg_obj = SimpleNamespace(**data)
            self.mutex.handle_request(msg_obj)

        elif action == 'MUTEX_REPLY':
            # Processar resposta de outros tratores
            self.mutex.handle_reply(sender_id, payload.get('granted', False))

        elif action == 'MUTEX_RELEASE':
            # Processar liberação de outros tratores
            self.mutex.handle_release(sender_id, payload.get('resource'))
            print(f"📢 {sender_id} liberou o silo!")

    def _send_mutex_message(self, message):
        """Callback para enviar mensagens de mutex via Kafka"""
        # A mensagem já vem formatada pelo RicartAgrawalaMutex
        # Precisamos apenas enviá-la via Kafka

        # Determinar o tópico com base na ação
        if message.action in ['MUTEX_OK', 'MUTEX_REPLY']:
            topic = 'plantation.mutex.reply'
        else:
            topic = 'plantation.mutex'

        # Converter mensagem para formato Kafka
        kafka_msg = {
            'message_type': 'COMMAND',
            'sender_id': message.sender_id,
            'recipient_id': message.recipient_id,
            'action': message.action,
            'payload': message.payload,
            'timestamp': message.timestamp,
            'lamport_timestamp': message.lamport_timestamp
        }

        self.producer.send(topic, kafka_msg)
        print(f"📡 Enviado {message.action} para {message.recipient_id}")
        self.producer.flush()

    def _show_mutex_status(self):
        """Mostra status atual da exclusão mútua"""
        state = self.mutex.get_state()
        print(f"""
🔒 STATUS DE EXCLUSÃO MÚTUA (Ricart-Agrawala):
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🚜 Trator: {self.tractor_id}
🔒 Estado: {state.name}
⏰ Relógio Lamport: {self.lamport_clock.get_time()}
👥 Frota: {', '.join(self.all_tractors)}

📊 Algoritmo Ricart-Agrawala:
  • REQUEST: Solicitação de acesso exclusivo
  • REPLY: Resposta dos pares
  • RELEASE: Liberação do recurso
""")

        if hasattr(self.mutex, 'current_request_timestamp'):
            print(f"🕐 Timestamp da solicitação: {self.mutex.current_request_timestamp}")

    def _show_fleet_status(self):
        """Mostra status da frota de tratores"""
        print(f"""
👥 STATUS DA FROTA DE TRATORES:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🚜 Este trator: {self.tractor_id}
🔗 Frota conectada: {', '.join(self.all_tractors)}
⏰ Sincronização: Relógio de Lamport
🔒 Coordenação: Ricart-Agrawala

📡 Tópicos Kafka:
  • plantation.mutex - Solicitações de acesso
  • plantation.mutex.reply - Respostas entre tratores
  • plantation.events - Eventos gerais
""")

    def _force_release_mutex(self):
        """Força liberação do mutex (emergência)"""
        print("⚠️  FORÇA LIBERAÇÃO DO MUTEX - PROCEDIMENTO DE EMERGÊNCIA")
        current_state = self.mutex.get_state()

        if current_state == MutexState.HELD:
            print("🔓 Forçando liberação do silo...")
            self.mutex.release_access()
            print("✅ Silo liberado com sucesso!")
        elif current_state == MutexState.REQUESTING:
            print("❌ Cancelando solicitação pendente...")
            # Implementar cancelamento se disponível na classe mutex
            print("⏸️ Solicitação cancelada")
        else:
            print("❌ Não há mutex para liberar")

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