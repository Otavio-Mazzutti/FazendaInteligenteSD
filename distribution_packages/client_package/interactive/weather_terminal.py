#!/usr/bin/env python3
"""
🌤️ Terminal Interativo da Estação Meteorológica - Etapa 5
Sistema de comandos condicionais com consultas ao sistema distribuído
"""

import sys
import os
import json
import time
import threading
import random
from typing import Dict, List
from kafka import KafkaProducer, KafkaConsumer
from datetime import datetime, timedelta
import argparse

# Setup path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

class WeatherTerminal:
    """Terminal interativo para operação de Estação Meteorológica"""

    def __init__(self, station_id: str, kafka_servers: List[str], location: str = "Field-Center"):
        self.station_id = station_id
        self.kafka_servers = kafka_servers
        self.location = location
        self.running = False

        # Dados meteorológicos atuais (simulados)
        self.current_weather = {
            'temperature': 25.0,
            'humidity': 60,
            'wind_speed': 10.0,
            'rain': False,
            'soil_moisture': 45,
            'atmospheric_pressure': 1013.25,
            'uv_index': 5
        }

        # Histórico e outros sensores
        self.weather_history = []
        self.sensor_status = {}
        self.alert_thresholds = {
            'temperature_high': 35,
            'temperature_low': 5,
            'humidity_high': 90,
            'wind_high': 30,
            'soil_dry': 20,
            'soil_wet': 80
        }

        # Kafka producer para enviar comandos
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        # Consumer para receber requests de outros sistemas
        self.consumer = KafkaConsumer(
            'plantation.commands',
            'plantation.queries',
            bootstrap_servers=kafka_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id=f'weather-terminal-{station_id}'
        )

        self.consumer_thread = None

    def start(self):
        """Inicia o terminal interativo"""
        print(f"\n{'='*60}")
        print(f"🌤️ TERMINAL DA ESTAÇÃO METEOROLÓGICA {self.station_id}")
        print(f"📍 Localização: {self.location}")
        print(f"{'='*60}")
        print(f"📡 Conectado ao Kafka: {', '.join(self.kafka_servers)}")
        print(f"🎯 Comandos disponíveis: 'help' para ver lista")
        print(f"{'='*60}\n")

        # Iniciar consumer em thread separada
        self.running = True
        self.consumer_thread = threading.Thread(target=self._consume_requests, daemon=True)
        self.consumer_thread.start()

        # Thread para envio automático de dados
        self.auto_thread = threading.Thread(target=self._auto_weather_updates, daemon=True)
        self.auto_thread.start()

        # Loop principal do terminal
        self._terminal_loop()

    def _consume_requests(self):
        """Thread para consumir requests de outros sistemas"""
        try:
            for message in self.consumer:
                if not self.running:
                    break

                data = message.value
                sender_id = data.get('sender_id', '')
                action = data.get('action', '')
                payload = data.get('payload', {})

                # Responder a pedidos de dados meteorológicos
                if action == 'GET_WEATHER' and payload.get('location') == self.location:
                    self._respond_weather_request(sender_id)
                elif action == 'GET_FORECAST' and payload.get('location') == self.location:
                    self._respond_forecast_request(sender_id)

        except Exception as e:
            if self.running:
                print(f"❌ Erro no consumer: {e}")

    def _auto_weather_updates(self):
        """Thread para envio automático de dados meteorológicos"""
        while self.running:
            try:
                # Simular mudanças graduais no tempo
                self._update_weather_simulation()

                # Enviar dados atualizados
                self._send_weather_data()

                # Verificar alertas
                self._check_weather_alerts()

                time.sleep(30)  # Envio a cada 30 segundos

            except Exception as e:
                if self.running:
                    print(f"❌ Erro no envio automático: {e}")
                time.sleep(5)

    def _update_weather_simulation(self):
        """Simula mudanças graduais no tempo"""
        # Temperatura (variação gradual)
        temp_change = random.uniform(-1, 1)
        self.current_weather['temperature'] = max(0, min(45,
            self.current_weather['temperature'] + temp_change))

        # Umidade
        humidity_change = random.randint(-5, 5)
        self.current_weather['humidity'] = max(0, min(100,
            self.current_weather['humidity'] + humidity_change))

        # Vento
        wind_change = random.uniform(-2, 2)
        self.current_weather['wind_speed'] = max(0, min(50,
            self.current_weather['wind_speed'] + wind_change))

        # Chuva (5% chance de mudança)
        if random.random() < 0.05:
            self.current_weather['rain'] = not self.current_weather['rain']

        # Solo (afetado pela chuva)
        if self.current_weather['rain']:
            self.current_weather['soil_moisture'] = min(100,
                self.current_weather['soil_moisture'] + random.randint(2, 8))
        else:
            self.current_weather['soil_moisture'] = max(0,
                self.current_weather['soil_moisture'] - random.uniform(0.5, 2))

    def _terminal_loop(self):
        """Loop principal do terminal"""
        try:
            while self.running:
                try:
                    command = input(f"\n🌤️ {self.station_id}> ").strip().lower()

                    if command in ['quit', 'exit', 'q']:
                        break
                    elif command == 'help':
                        self._show_help()
                    elif command == 'status':
                        self._show_status()
                    elif command == 'weather':
                        self._show_current_weather()
                    elif command == 'history':
                        self._show_weather_history()
                    elif command == 'sensors':
                        self._show_sensor_status()
                    elif command == 'alert':
                        self._manual_alert()
                    elif command.startswith('forecast'):
                        self._generate_forecast(command)
                    elif command == 'calibrate':
                        self._calibrate_sensors()
                    elif command.startswith('set'):
                        self._handle_set_command(command)
                    elif command == 'broadcast':
                        self._broadcast_weather()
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
🌤️ COMANDOS DISPONÍVEIS PARA {self.station_id}:

📊 MONITORAMENTO:
  • status          - Mostra status da estação
  • weather          - Dados meteorológicos atuais
  • sensors          - Status dos sensores
  • history          - Histórico meteorológico

🔮 ANÁLISES:
  • forecast [horas] - Previsão para próximas horas (padrão: 24h)
  • alert            - Emitir alerta meteorológico manual

🔧 CONFIGURAÇÃO:
  • calibrate        - Calibrar sensores
  • set [param] [val]- Ajustar parâmetro (ex: set temp 30)
  • broadcast        - Transmitir dados imediatamente

❓ OUTROS:
  • help             - Mostra esta ajuda
  • quit/exit        - Sair do terminal

💡 EXEMPLOS:
  forecast 12        - Previsão para 12 horas
  set temp 25        - Simular temperatura 25°C
  alert              - Emitir alerta meteorológico
        """)

    def _show_status(self):
        """Mostra status atual da estação"""
        alerts = self._check_current_alerts()
        print(f"""
🌤️ STATUS DA ESTAÇÃO {self.station_id}:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📍 Localização: {self.location}
📡 Sistema: Conectado ao Kafka
🕐 Horário: {datetime.now().strftime('%H:%M:%S')}
🌡️  Temperatura: {self.current_weather['temperature']:.1f}°C
💧 Umidade: {self.current_weather['humidity']}%
💨 Vento: {self.current_weather['wind_speed']:.1f} km/h
🌧️  Chuva: {"Sim" if self.current_weather['rain'] else "Não"}

🚨 ALERTAS ATIVOS: {len(alerts)}
""")
        for alert in alerts:
            print(f"  ⚠️  {alert}")

    def _show_current_weather(self):
        """Mostra dados meteorológicos detalhados"""
        weather = self.current_weather
        print(f"""
🌤️ DADOS METEOROLÓGICOS COMPLETOS - {self.location}:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

🌡️  Temperatura: {weather['temperature']:.1f}°C
💧 Umidade do ar: {weather['humidity']}%
💨 Vento: {weather['wind_speed']:.1f} km/h
🌧️  Chuva: {"🌧️  Sim" if weather['rain'] else "☀️  Não"}
🌱 Umidade do solo: {weather['soil_moisture']:.1f}%
📊 Pressão atmosférica: {weather['atmospheric_pressure']:.2f} hPa
☀️  Índice UV: {weather['uv_index']}

📅 Última atualização: {datetime.now().strftime('%H:%M:%S')}

🎯 INTERPRETAÇÃO:
  • Temperatura: {self._interpret_temperature(weather['temperature'])}
  • Umidade: {self._interpret_humidity(weather['humidity'])}
  • Vento: {self._interpret_wind(weather['wind_speed'])}
  • Solo: {self._interpret_soil(weather['soil_moisture'])}
""")

    def _interpret_temperature(self, temp):
        if temp < 10: return "🥶 Muito frio"
        elif temp < 20: return "❄️  Frio"
        elif temp < 30: return "🌡️  Adequada"
        elif temp < 35: return "🌞 Quente"
        else: return "🔥 Muito quente"

    def _interpret_humidity(self, humidity):
        if humidity < 30: return "🏜️  Muito seco"
        elif humidity < 60: return "🌤️  Normal"
        elif humidity < 80: return "💧 Úmido"
        else: return "🌊 Muito úmido"

    def _interpret_wind(self, wind):
        if wind < 10: return "🍃 Brisa leve"
        elif wind < 20: return "💨 Vento moderado"
        elif wind < 30: return "🌪️  Vento forte"
        else: return "🌀 Muito forte"

    def _interpret_soil(self, moisture):
        if moisture < 20: return "🟤 Seco - necessária irrigação"
        elif moisture < 40: return "🟫 Pouco úmido"
        elif moisture < 70: return "🟢 Ideal para cultivo"
        else: return "🔵 Muito úmido"

    def _show_weather_history(self):
        """Mostra histórico meteorológico"""
        print(f"""
📈 HISTÓRICO METEOROLÓGICO - ÚLTIMAS 5 LEITURAS:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")
        if not self.weather_history:
            print("❌ Nenhum histórico disponível ainda")
            return

        for entry in self.weather_history[-5:]:
            timestamp = entry['timestamp']
            data = entry['data']
            print(f"""
⏰ {timestamp}:
   Temp: {data['temperature']:.1f}°C | Umidade: {data['humidity']}% |
   Vento: {data['wind_speed']:.1f} km/h | Chuva: {"Sim" if data['rain'] else "Não"}
""")

    def _show_sensor_status(self):
        """Mostra status dos sensores"""
        print(f"""
🔧 STATUS DOS SENSORES:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

✅ Sensor de Temperatura: Operacional
✅ Sensor de Umidade: Operacional
✅ Anemômetro (vento): Operacional
✅ Pluviômetro (chuva): Operacional
✅ Sensor de Solo: Operacional
✅ Barômetro: Operacional
✅ Sensor UV: Operacional

🔄 Última calibração: Há 2 dias
⏰ Próxima manutenção: Em 5 dias
""")

    def _generate_forecast(self, command):
        """Gera previsão meteorológica"""
        parts = command.split()
        hours = int(parts[1]) if len(parts) > 1 else 24

        print(f"""
🔮 PREVISÃO METEOROLÓGICA - PRÓXIMAS {hours}H:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📊 Baseado em dados atuais e tendências locais:
""")

        current_temp = self.current_weather['temperature']
        current_humidity = self.current_weather['humidity']

        for i in range(0, min(hours, 48), 6):  # A cada 6 horas
            future_time = datetime.now() + timedelta(hours=i)

            # Simular variações baseadas na hora do dia
            hour = future_time.hour
            temp_variation = 0
            if 6 <= hour <= 12:  # Manhã
                temp_variation = random.uniform(2, 5)
            elif 12 <= hour <= 18:  # Tarde
                temp_variation = random.uniform(3, 7)
            elif 18 <= hour <= 22:  # Noite
                temp_variation = random.uniform(-2, 2)
            else:  # Madrugada
                temp_variation = random.uniform(-5, -2)

            forecast_temp = max(0, current_temp + temp_variation + random.uniform(-3, 3))
            forecast_humidity = max(10, min(100, current_humidity + random.randint(-15, 15)))
            rain_chance = random.randint(0, 100)

            print(f"""
⏰ {future_time.strftime('%d/%m %H:00')}:
   🌡️  {forecast_temp:.1f}°C | 💧 {forecast_humidity}% | 🌧️  {rain_chance}% chuva
""")

        # Enviar previsão via Kafka
        forecast_msg = {
            'message_type': 'EVENT',
            'sender_id': self.station_id,
            'action': 'FORECAST_GENERATED',
            'payload': {
                'location': self.location,
                'forecast_hours': hours,
                'generated_at': datetime.now().isoformat()
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.events', forecast_msg)
        self.producer.flush()
        print("📡 Previsão enviada para o sistema!")

    def _manual_alert(self):
        """Emite alerta meteorológico manual"""
        print(f"""
🚨 EMITIR ALERTA METEOROLÓGICO:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Tipos de alerta disponíveis:
1. 🌩️  Tempestade
2. 🌪️  Vento forte
3. 🌡️  Temperatura extrema
4. 🌧️  Chuva intensa
5. ❄️  Geada
6. ☀️  Ondas de calor

Digite o número do alerta (1-6): """)

        try:
            choice = input().strip()
            alert_types = {
                '1': {'type': 'tempestade', 'icon': '🌩️', 'severity': 'HIGH'},
                '2': {'type': 'vento_forte', 'icon': '🌪️', 'severity': 'MEDIUM'},
                '3': {'type': 'temperatura_extrema', 'icon': '🌡️', 'severity': 'MEDIUM'},
                '4': {'type': 'chuva_intensa', 'icon': '🌧️', 'severity': 'HIGH'},
                '5': {'type': 'geada', 'icon': '❄️', 'severity': 'HIGH'},
                '6': {'type': 'onda_calor', 'icon': '☀️', 'severity': 'MEDIUM'}
            }

            if choice in alert_types:
                alert = alert_types[choice]

                print(f"\n{alert['icon']} ALERTA DE {alert['type'].upper()} EMITIDO!")
                print(f"📍 Local: {self.location}")
                print(f"⚠️  Severidade: {alert['severity']}")
                print(f"🕐 Emitido às: {datetime.now().strftime('%H:%M:%S')}")

                # Enviar alerta via Kafka
                alert_msg = {
                    'message_type': 'EVENT',
                    'sender_id': self.station_id,
                    'action': 'WEATHER_ALERT',
                    'payload': {
                        'alert_type': alert['type'],
                        'severity': alert['severity'],
                        'location': self.location,
                        'manual': True,
                        'current_weather': self.current_weather.copy()
                    },
                    'timestamp': datetime.now().isoformat()
                }

                self.producer.send('plantation.events', alert_msg)
                self.producer.flush()
                print("📡 Alerta transmitido para todos os sistemas!")

            else:
                print("❌ Opção inválida")

        except ValueError:
            print("❌ Entrada inválida")

    def _calibrate_sensors(self):
        """Calibra sensores da estação"""
        print(f"""
🔧 CALIBRANDO SENSORES...
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

⏳ Verificando sensor de temperatura... ✅
⏳ Verificando sensor de umidade... ✅
⏳ Verificando anemômetro... ✅
⏳ Verificando pluviômetro... ✅
⏳ Verificando sensor de solo... ✅
⏳ Verificando barômetro... ✅

✅ CALIBRAÇÃO CONCLUÍDA COM SUCESSO!
📊 Todos os sensores estão operando dentro dos parâmetros normais.
""")

        # Enviar confirmação via Kafka
        calib_msg = {
            'message_type': 'EVENT',
            'sender_id': self.station_id,
            'action': 'SENSOR_CALIBRATION',
            'payload': {
                'location': self.location,
                'status': 'success',
                'calibrated_at': datetime.now().isoformat()
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.events', calib_msg)
        self.producer.flush()
        print("📡 Relatório de calibração enviado!")

    def _handle_set_command(self, command):
        """Manuseia comando de ajuste manual de parâmetros"""
        try:
            parts = command.split()
            if len(parts) != 3:
                print("❌ Uso: set <parâmetro> <valor>")
                return

            param = parts[1].lower()
            value = float(parts[2])

            param_map = {
                'temp': 'temperature',
                'temperatura': 'temperature',
                'humidity': 'humidity',
                'umidade': 'humidity',
                'wind': 'wind_speed',
                'vento': 'wind_speed',
                'soil': 'soil_moisture',
                'solo': 'soil_moisture'
            }

            if param in param_map:
                actual_param = param_map[param]
                old_value = self.current_weather[actual_param]
                self.current_weather[actual_param] = value

                print(f"✅ {actual_param} ajustado de {old_value} para {value}")
                print("🔄 Transmitindo dados atualizados...")

                self._send_weather_data()
            else:
                print(f"❌ Parâmetro desconhecido: {param}")
                print("💡 Parâmetros disponíveis: temp, humidity, wind, soil")

        except ValueError:
            print("❌ Valor inválido. Use números.")

    def _broadcast_weather(self):
        """Transmite dados meteorológicos imediatamente"""
        print("📡 Transmitindo dados meteorológicos...")
        self._send_weather_data()
        print("✅ Dados transmitidos para todos os sistemas!")

    def _send_weather_data(self):
        """Envia dados meteorológicos via Kafka"""
        # Adicionar ao histórico
        self.weather_history.append({
            'timestamp': datetime.now().strftime('%H:%M:%S'),
            'data': self.current_weather.copy()
        })

        # Manter apenas últimas 20 entradas
        if len(self.weather_history) > 20:
            self.weather_history.pop(0)

        # Enviar dados via Kafka
        weather_msg = {
            'message_type': 'EVENT',
            'sender_id': self.station_id,
            'action': 'DADOS_CAPTURADOS',
            'payload': {
                'location': self.location,
                **self.current_weather
            },
            'timestamp': datetime.now().isoformat()
        }

        self.producer.send('plantation.events', weather_msg)
        self.producer.flush()

    def _check_weather_alerts(self):
        """Verifica e envia alertas automáticos"""
        alerts = self._check_current_alerts()

        for alert in alerts:
            alert_msg = {
                'message_type': 'EVENT',
                'sender_id': self.station_id,
                'action': 'WEATHER_ALERT',
                'payload': {
                    'alert_type': 'automatic',
                    'message': alert,
                    'location': self.location,
                    'current_weather': self.current_weather.copy()
                },
                'timestamp': datetime.now().isoformat()
            }
            self.producer.send('plantation.events', alert_msg)

        if alerts:
            self.producer.flush()

    def _check_current_alerts(self):
        """Verifica alertas baseados nos dados atuais"""
        alerts = []
        w = self.current_weather

        if w['temperature'] > self.alert_thresholds['temperature_high']:
            alerts.append(f"Temperatura alta: {w['temperature']:.1f}°C")
        elif w['temperature'] < self.alert_thresholds['temperature_low']:
            alerts.append(f"Temperatura baixa: {w['temperature']:.1f}°C")

        if w['humidity'] > self.alert_thresholds['humidity_high']:
            alerts.append(f"Umidade alta: {w['humidity']}%")

        if w['wind_speed'] > self.alert_thresholds['wind_high']:
            alerts.append(f"Vento forte: {w['wind_speed']:.1f} km/h")

        if w['soil_moisture'] < self.alert_thresholds['soil_dry']:
            alerts.append(f"Solo seco: {w['soil_moisture']:.1f}%")
        elif w['soil_moisture'] > self.alert_thresholds['soil_wet']:
            alerts.append(f"Solo encharcado: {w['soil_moisture']:.1f}%")

        return alerts

    def _respond_weather_request(self, requester_id):
        """Responde a pedido de dados meteorológicos"""
        response_msg = {
            'message_type': 'EVENT',
            'sender_id': self.station_id,
            'action': 'WEATHER_RESPONSE',
            'payload': {
                'requested_by': requester_id,
                'location': self.location,
                **self.current_weather
            },
            'timestamp': datetime.now().isoformat()
        }
        self.producer.send('plantation.events', response_msg)
        self.producer.flush()

    def _respond_forecast_request(self, requester_id):
        """Responde a pedido de previsão"""
        # Previsão simples para próximas 6 horas
        forecast_data = []
        for i in range(1, 7):
            future_temp = self.current_weather['temperature'] + random.uniform(-3, 3)
            forecast_data.append({
                'hour': i,
                'temperature': round(future_temp, 1),
                'rain_probability': random.randint(0, 100)
            })

        response_msg = {
            'message_type': 'EVENT',
            'sender_id': self.station_id,
            'action': 'FORECAST_RESPONSE',
            'payload': {
                'requested_by': requester_id,
                'location': self.location,
                'forecast': forecast_data
            },
            'timestamp': datetime.now().isoformat()
        }
        self.producer.send('plantation.events', response_msg)
        self.producer.flush()

    def stop(self):
        """Para o terminal"""
        print(f"\n🛑 Encerrando terminal da estação {self.station_id}...")
        self.running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=1)
        self.producer.close()
        print("✅ Terminal encerrado com sucesso!")

def main():
    parser = argparse.ArgumentParser(description='Terminal Interativo da Estação Meteorológica')
    parser.add_argument('--id', default='weather-01', help='ID da estação')
    parser.add_argument('--location', default='Field-Center', help='Localização da estação')
    parser.add_argument('--kafka-server', default='localhost:9092', help='Servidor Kafka')

    args = parser.parse_args()

    terminal = WeatherTerminal(args.id, [args.kafka_server], args.location)

    try:
        terminal.start()
    except KeyboardInterrupt:
        print("\n🛑 Interrompido pelo usuário")
    finally:
        terminal.stop()

if __name__ == '__main__':
    main()