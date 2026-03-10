#!/usr/bin/env python3
"""
Dashboard Simples - Sistema Distribuído
Mostra mensagens Kafka em tempo real
"""

import sys
import time
import json
import threading
from kafka import KafkaConsumer
from flask import Flask, render_template_string
from flask_socketio import SocketIO, emit

# Setup path
sys.path.insert(0, '.')

app = Flask(__name__)
app.config['SECRET_KEY'] = 'plantation_secret'
socketio = SocketIO(app, cors_allowed_origins="*")

# Store received messages
messages_buffer = []
MAX_MESSAGES = 50

# HTML Template
HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>Dashboard - Sistema Distribuído</title>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.0.1/socket.io.js"></script>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; background: #f0f8ff; }
        .header { background: #2c5aa0; color: white; padding: 20px; border-radius: 10px; }
        .stats { display: flex; gap: 20px; margin: 20px 0; }
        .stat-box { background: white; padding: 15px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); flex: 1; }
        .messages { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .message { border-left: 4px solid #2c5aa0; margin: 10px 0; padding: 10px; background: #f9f9f9; }
        .message-sender { font-weight: bold; color: #2c5aa0; }
        .message-action { color: #666; }
        .message-payload { background: #e8f4f8; padding: 5px; margin: 5px 0; font-family: monospace; }
        .status-indicator { width: 12px; height: 12px; border-radius: 50%; display: inline-block; margin-right: 8px; }
        .status-online { background: #4CAF50; }
        .status-offline { background: #f44336; }
    </style>
</head>
<body>
    <div class="header">
        <h1>🌱 Sistema de Gestão de Plantação - Etapa 5</h1>
        <p>Dashboard em Tempo Real com Kafka Middleware</p>
    </div>

    <div class="stats">
        <div class="stat-box">
            <h3>📊 Status do Sistema</h3>
            <p><span id="kafka-status" class="status-indicator status-offline"></span>Kafka: <span id="kafka-text">Conectando...</span></p>
            <p>📨 Mensagens: <span id="message-count">0</span></p>
            <p>⏰ Última Atualização: <span id="last-update">-</span></p>
        </div>
        <div class="stat-box">
            <h3>🚜 Componentes Ativos</h3>
            <p>Tratores: <span id="tractor-count">0</span></p>
            <p>Drones: <span id="drone-count">0</span></p>
            <p>Sensores: <span id="sensor-count">0</span></p>
        </div>
    </div>

    <div class="messages">
        <h3>📡 Mensagens Kafka em Tempo Real</h3>
        <div id="messages-list">
            <p>Aguardando mensagens...</p>
        </div>
    </div>

    <script>
        const socket = io();
        let messageCount = 0;
        let components = { tractors: new Set(), drones: new Set(), sensors: new Set() };

        socket.on('connect', function() {
            document.getElementById('kafka-status').className = 'status-indicator status-online';
            document.getElementById('kafka-text').textContent = 'Conectado';
        });

        socket.on('disconnect', function() {
            document.getElementById('kafka-status').className = 'status-indicator status-offline';
            document.getElementById('kafka-text').textContent = 'Desconectado';
        });

        socket.on('kafka_message', function(data) {
            messageCount++;
            document.getElementById('message-count').textContent = messageCount;
            document.getElementById('last-update').textContent = new Date().toLocaleTimeString();

            // Update component counts
            if (data.sender_id) {
                if (data.sender_id.includes('tractor')) components.tractors.add(data.sender_id);
                if (data.sender_id.includes('drone')) components.drones.add(data.sender_id);
                if (data.sender_id.includes('weather') || data.sender_id.includes('sensor')) components.sensors.add(data.sender_id);
            }

            document.getElementById('tractor-count').textContent = components.tractors.size;
            document.getElementById('drone-count').textContent = components.drones.size;
            document.getElementById('sensor-count').textContent = components.sensors.size;

            // Add message to list
            const messagesList = document.getElementById('messages-list');
            const messageDiv = document.createElement('div');
            messageDiv.className = 'message';

            const payload = data.payload ? JSON.stringify(data.payload, null, 2) : 'Vazio';

            messageDiv.innerHTML = `
                <div class="message-sender">👤 ${data.sender_id || 'Desconhecido'}</div>
                <div class="message-action">🎯 Ação: ${data.action || 'N/A'}</div>
                <div class="message-payload">📦 Dados: ${payload}</div>
                <small>⏰ ${new Date(data.timestamp).toLocaleString()}</small>
            `;

            messagesList.insertBefore(messageDiv, messagesList.firstChild);

            // Keep only last 50 messages
            while (messagesList.children.length > 50) {
                messagesList.removeChild(messagesList.lastChild);
            }
        });

        // Send test message every 10 seconds to keep connection alive
        setInterval(() => {
            socket.emit('ping');
        }, 10000);
    </script>
</body>
</html>
"""

@app.route('/')
def dashboard():
    return render_template_string(HTML_TEMPLATE)

@socketio.on('connect')
def on_connect():
    print('🌐 Cliente conectado ao dashboard')
    # Send recent messages to new client
    for msg in messages_buffer[-10:]:
        emit('kafka_message', msg)

@socketio.on('ping')
def on_ping():
    pass

def kafka_consumer_thread():
    """Thread para consumir mensagens Kafka"""
    try:
        consumer = KafkaConsumer(
            'plantation.events',
            'plantation.commands',
            'plantation.heartbeat',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id='dashboard-consumer'
        )

        print('🎧 Consumer Kafka iniciado - ouvindo mensagens...')

        for message in consumer:
            try:
                msg_data = message.value

                # Add to buffer
                messages_buffer.append(msg_data)
                if len(messages_buffer) > MAX_MESSAGES:
                    messages_buffer.pop(0)

                # Send to all connected clients
                socketio.emit('kafka_message', msg_data)

                print(f'📨 {msg_data.get("sender_id", "?")} -> {msg_data.get("action", "?")}')

            except Exception as e:
                print(f'❌ Erro ao processar mensagem: {e}')

    except Exception as e:
        print(f'❌ Erro no consumer Kafka: {e}')

def start_kafka_consumer():
    """Inicia consumer em thread separada"""
    thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    thread.start()

if __name__ == '__main__':
    print('🖥️  Iniciando Dashboard Simples')
    print('📡 Kafka: localhost:9092')
    print('🌐 Dashboard: http://localhost:5001')

    # Start Kafka consumer
    start_kafka_consumer()

    # Start Flask app
    try:
        socketio.run(app, host='0.0.0.0', port=5001, debug=False, allow_unsafe_werkzeug=True)
    except KeyboardInterrupt:
        print('\n🛑 Dashboard parado')