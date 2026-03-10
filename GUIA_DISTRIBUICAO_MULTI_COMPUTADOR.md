# 🖥️ Guia Completo: Distribuição Multi-Computador
**Sistema Distribuído de Plantação - Etapa 5**

---

## 📋 **Visão Geral da Distribuição**

Este guia permite executar o sistema em **4-6 computadores diferentes** na mesma rede, cada um executando componentes específicos do sistema distribuído.

### 🎯 **Arquitetura Distribuída**
```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   COMPUTADOR 1  │    │   COMPUTADOR 2  │    │   COMPUTADOR 3  │
│  ☁️ Kafka Server │◄──►│  🌤️ Weather-01  │    │   🚁 Drone-01   │
│  📊 Dashboard   │    │     Terminal    │    │     Terminal    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         ▲                        ▲                        ▲
         │                        │                        │
         ▼                        ▼                        ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   COMPUTADOR 4  │    │   COMPUTADOR 5  │    │   COMPUTADOR 6  │
│  🚜 Tractor-01  │    │  🚜 Tractor-02  │    │  🌤️ Weather-02  │
│     Terminal    │    │     Terminal    │    │     Terminal    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

---

## 🔧 **Pré-Requisitos**

### **Em Todos os Computadores:**
- **Python 3.7+** instalado
- **Mesma rede local** (Wi-Fi ou cabeada)
- **Firewall** configurado para permitir comunicação

### **Apenas no Computador 1 (Servidor):**
- **Docker** instalado (para Kafka)
- **Porta 9092** (Kafka) e **5001** (Dashboard) livres

---

## 💾 **O Que Baixar em Cada Computador**

### ❌ **NÃO precisa baixar o projeto inteiro em todos!**

### ✅ **Distribuição Otimizada:**

#### **📁 Computador 1 (Kafka + Dashboard):**
```
projeto/
├── requirements.txt          # Dependências
├── simple_dashboard.py       # Dashboard web
└── setup_scripts/
    └── start_server.sh       # Script de inicialização
```

#### **📁 Computadores 2-6 (Terminais):**
```
projeto/
├── requirements.txt          # Apenas kafka-python
├── interactive/
│   ├── drone_terminal.py     # Para drones
│   ├── tractor_terminal.py   # Para tratores
│   ├── weather_terminal.py   # Para sensores
│   └── common/
│       ├── core/             # Algoritmos básicos
│       ├── shared/           # Protocolo de mensagens
│       └── kafkalib/         # Cliente Kafka
└── setup_scripts/
    └── start_terminal.sh     # Script de inicialização
```

---

## 🚀 **Setup Passo a Passo**

### **🖥️ COMPUTADOR 1: Servidor Central (Kafka + Dashboard)**

#### **Passo 1.1: Preparar ambiente**
```bash
# Criar diretório
mkdir sistema_distribuido_server
cd sistema_distribuido_server

# Baixar arquivos necessários
# (copiar simple_dashboard.py, requirements.txt)

# Instalar dependências
python3 -m venv venv
source venv/bin/activate  # Linux/Mac
# ou
venv\Scripts\activate     # Windows

pip install kafka-python flask flask-socketio
```

#### **Passo 1.2: Descobrir IP do computador**
```bash
# Linux/Mac
ip addr show | grep "inet " | grep -v "127.0.0.1"
# ou
ifconfig | grep "inet " | grep -v "127.0.0.1"

# Windows
ipconfig | findstr "IPv4"

# Exemplo de saída: 192.168.1.100
# ⚠️ ANOTE ESTE IP - será usado pelos outros computadores!
```

#### **Passo 1.3: Configurar Firewall**
```bash
# Linux (Ubuntu/Debian)
sudo ufw allow 9092  # Kafka
sudo ufw allow 5001  # Dashboard

# Windows - No Firewall do Windows:
# Criar regras de entrada para portas 9092 e 5001

# Mac
# Ir em Preferências do Sistema > Segurança > Firewall
# Permitir conexões nas portas 9092 e 5001
```

#### **Passo 1.4: Iniciar Kafka**
```bash
# Opção A: Docker (Recomendado)
docker run -d --name kafka-server \
  -p 9092:9092 \
  apache/kafka:latest

# Opção B: Kafka local
# (Download do site oficial do Apache Kafka)
```

#### **Passo 1.5: Iniciar Dashboard**
```bash
cd sistema_distribuido_server
source venv/bin/activate
python3 simple_dashboard.py

# Dashboard estará em: http://SEU_IP:5001
# Exemplo: http://192.168.1.100:5001
```

### **🖥️ COMPUTADORES 2-6: Terminais Clientes**

#### **Passo 2.1: Preparar ambiente**
```bash
# Em cada computador cliente
mkdir sistema_distribuido_client
cd sistema_distribuido_client

# Instalar dependências
python3 -m venv venv
source venv/bin/activate  # Linux/Mac
# ou
venv\Scripts\activate     # Windows

pip install kafka-python
```

#### **Passo 2.2: Copiar arquivos necessários**
```
# Copiar para cada computador:
# - interactive/drone_terminal.py (para computador do drone)
# - interactive/tractor_terminal.py (para computadores dos tratores)
# - interactive/weather_terminal.py (para computadores das estações)
# - Diretórios: core/, shared/, kafkalib/
```

#### **Passo 2.3: Testar conectividade**
```bash
# Substituir 192.168.1.100 pelo IP do Computador 1
python3 -c "
from kafka import KafkaProducer
import json
try:
    producer = KafkaProducer(
        bootstrap_servers=['192.168.1.100:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    print('✅ Conectado ao Kafka!')
    producer.close()
except Exception as e:
    print(f'❌ Erro: {e}')
    print('Verifique IP e firewall do servidor')
"
```

---

## 🎮 **Executando o Sistema**

### **📋 Ordem de Inicialização:**

#### **1️⃣ Primeiro: Computador 1 (Servidor)**
```bash
# Terminal 1: Kafka já está rodando via Docker
# Terminal 2: Dashboard
cd sistema_distribuido_server
source venv/bin/activate
python3 simple_dashboard.py
```
**✅ Dashboard acessível em: http://192.168.1.100:5001**

#### **2️⃣ Segundo: Computador 2 (Estação Meteorológica)**
```bash
cd sistema_distribuido_client
source venv/bin/activate
python3 interactive/weather_terminal.py \
    --id weather-01 \
    --location "North-Field" \
    --kafka-server 192.168.1.100:9092
```

#### **3️⃣ Terceiro: Computador 3 (Drone)**
```bash
cd sistema_distribuido_client
source venv/bin/activate
python3 interactive/drone_terminal.py \
    --id drone-01 \
    --kafka-server 192.168.1.100:9092
```

#### **4️⃣ Quarto: Computador 4 (Trator 1)**
```bash
cd sistema_distribuido_client
source venv/bin/activate
python3 interactive/tractor_terminal.py \
    --id tractor-01 \
    --kafka-server 192.168.1.100:9092
```

#### **5️⃣ Quinto: Computador 5 (Trator 2)**
```bash
cd sistema_distribuido_client
source venv/bin/activate
python3 interactive/tractor_terminal.py \
    --id tractor-02 \
    --kafka-server 192.168.1.100:9092
```

#### **6️⃣ Sexto: Computador 6 (Estação 2) - Opcional**
```bash
cd sistema_distribuido_client
source venv/bin/activate
python3 interactive/weather_terminal.py \
    --id weather-02 \
    --location "South-Field" \
    --kafka-server 192.168.1.100:9092
```

---

## 🎯 **Demonstração: Cenários Didáticos**

### **🌧️ Cenário 1: Chuva Impede Operações**

#### **No Computador 2 (Weather):**
```bash
weather-01> set rain true
weather-01> broadcast
```

#### **No Computador 3 (Drone):**
```bash
drone-01> weather          # Ver que está chovendo
drone-01> patrol Zone-A    # ❌ CANCELADO - Chuva detectada!
```

#### **No Computador 4 (Trator):**
```bash
tractor-01> harvest Zone-B # ❌ CANCELADO - Chuva detectada!
```

#### **No Computador 1 (Dashboard):**
**✅ Ver mensagens de cancelamento em tempo real!**

### **🌱 Cenário 2: Condições de Solo**

#### **No Computador 2 (Weather):**
```bash
weather-01> set soil_moisture 10  # Solo muito seco
weather-01> broadcast
```

#### **No Computador 4 (Trator):**
```bash
tractor-01> plant Zone-C   # ❌ CANCELADO - Solo muito seco!
```

#### **No Computador 2 (Weather):**
```bash
weather-01> set soil_moisture 50  # Solo adequado
weather-01> broadcast
```

#### **No Computador 4 (Trator):**
```bash
tractor-01> plant Zone-C   # ✅ SUCESSO - Solo adequado!
```

### **🏭 Cenário 3: Exclusão Mútua**

#### **No Computador 4 (Trator-01):**
```bash
tractor-01> silo           # ✅ Acesso concedido
```

#### **No Computador 5 (Trator-02):**
```bash
tractor-02> silo           # ❌ Acesso negado - ocupado por tractor-01
```

#### **No Dashboard:**
**✅ Ver coordenação de exclusão mútua via Kafka!**

### **📊 Visualização no Dashboard**

**Acesse: http://192.168.1.100:5001**

Você verá em **tempo real**:
- 📨 **Todas as mensagens** entre componentes
- 🎯 **Decisões condicionais** (aprovações/cancelamentos)
- 📊 **Contadores** de tratores, drones, sensores ativos
- ⚡ **Comunicação Kafka** ao vivo

---

## 🛠️ **Troubleshooting**

### **❌ Problema: "Connection refused" ao Kafka**
**Solução:**
```bash
# Verificar se Kafka está rodando no servidor
docker ps | grep kafka

# Testar conectividade
telnet 192.168.1.100 9092

# Verificar firewall
sudo ufw status  # Linux
```

### **❌ Problema: Import errors**
**Solução:**
```bash
# Verificar estrutura de diretórios
ls -la interactive/
ls -la core/
ls -la shared/

# Reinstalar dependências
pip install --upgrade kafka-python
```

### **❌ Problema: Dashboard não carrega**
**Solução:**
```bash
# Verificar se Flask está instalado
pip install flask flask-socketio

# Acessar via IP correto
http://192.168.1.100:5001  # Não localhost!
```

### **❌ Problema: Terminais não comunicam**
**Solução:**
```bash
# Verificar logs do Kafka
docker logs kafka-server

# Testar producer/consumer simples
python3 -c "
from kafka import KafkaProducer, KafkaConsumer
# Teste básico...
"
```

---

## 📁 **Scripts de Automação**

### **🔧 Para o Computador 1 (Servidor):**
```bash
#!/bin/bash
# start_server.sh

echo "🚀 Iniciando Servidor Central..."

# Iniciar Kafka
docker run -d --name kafka-server -p 9092:9092 apache/kafka:latest

# Aguardar Kafka inicializar
sleep 10

# Mostrar IP
echo "📍 IP do servidor:"
ip addr show | grep "inet " | grep -v "127.0.0.1"

# Iniciar Dashboard
echo "📊 Iniciando Dashboard..."
source venv/bin/activate
python3 simple_dashboard.py
```

### **🔧 Para os Computadores Clientes:**
```bash
#!/bin/bash
# start_terminal.sh

SERVER_IP="192.168.1.100"  # Alterar conforme necessário
TERMINAL_TYPE="$1"         # drone, tractor, weather
TERMINAL_ID="$2"           # drone-01, tractor-01, etc.

echo "🎯 Iniciando terminal: $TERMINAL_TYPE-$TERMINAL_ID"
echo "📡 Conectando ao servidor: $SERVER_IP"

source venv/bin/activate

case $TERMINAL_TYPE in
    "drone")
        python3 interactive/drone_terminal.py --id $TERMINAL_ID --kafka-server $SERVER_IP:9092
        ;;
    "tractor")
        python3 interactive/tractor_terminal.py --id $TERMINAL_ID --kafka-server $SERVER_IP:9092
        ;;
    "weather")
        python3 interactive/weather_terminal.py --id $TERMINAL_ID --location "Field-$TERMINAL_ID" --kafka-server $SERVER_IP:9092
        ;;
    *)
        echo "❌ Tipo inválido. Use: drone, tractor, ou weather"
        exit 1
        ;;
esac
```

**Uso:**
```bash
# No computador do drone
./start_terminal.sh drone drone-01

# No computador do trator
./start_terminal.sh tractor tractor-01

# No computador da estação
./start_terminal.sh weather weather-01
```

---

## 🎉 **Resultado Final**

### **✅ Sistema Funcionando:**
- **5-6 computadores** comunicando via Kafka
- **Tomada de decisão distribuída** em tempo real
- **Dashboard visual** mostrando toda comunicação
- **Comandos condicionais** funcionando entre máquinas
- **Algoritmos distribuídos** (mutex, election) operando

### **🎓 Perfeito para Demonstração de:**
- **Sistemas Distribuídos** na prática
- **Middleware** (Kafka) funcionando
- **Coordenação** entre processos autônomos
- **Tolerância a falhas** (pare um terminal, outros continuam)
- **Escalabilidade** (adicione mais computadores facilmente)

**🚀 Sistema pronto para apresentação acadêmica ou demonstração didática!**