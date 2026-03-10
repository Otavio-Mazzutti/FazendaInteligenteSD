#!/bin/bash
# 🖥️ Setup Script para Computador 1 (Servidor Kafka + Dashboard)
# Sistema Distribuído de Plantação - Etapa 5

set -e  # Para em caso de erro

echo "🚀 CONFIGURAÇÃO DO SERVIDOR CENTRAL"
echo "=================================="
echo ""

# Cores para output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Detectar sistema operacional
OS="Unknown"
if [[ "$OSTYPE" == "linux-gnu"* ]]; then
    OS="Linux"
elif [[ "$OSTYPE" == "darwin"* ]]; then
    OS="MacOS"
elif [[ "$OSTYPE" == "msys" ]] || [[ "$OSTYPE" == "cygwin" ]]; then
    OS="Windows"
fi

echo -e "${BLUE}Sistema detectado: $OS${NC}"
echo ""

# 1. Verificar Python
echo -e "${YELLOW}1. Verificando Python...${NC}"
if command -v python3 &> /dev/null; then
    PYTHON_VERSION=$(python3 --version)
    echo -e "${GREEN}✓ Python encontrado: $PYTHON_VERSION${NC}"
else
    echo -e "${RED}❌ Python 3 não encontrado!${NC}"
    echo "Instale Python 3.7+ antes de continuar"
    exit 1
fi

# 2. Verificar Docker
echo -e "${YELLOW}2. Verificando Docker...${NC}"
if command -v docker &> /dev/null; then
    echo -e "${GREEN}✓ Docker encontrado${NC}"

    # Verificar se Docker está rodando
    if docker info &> /dev/null; then
        echo -e "${GREEN}✓ Docker está rodando${NC}"
    else
        echo -e "${RED}❌ Docker não está rodando!${NC}"
        echo "Inicie o Docker antes de continuar"
        exit 1
    fi
else
    echo -e "${RED}❌ Docker não encontrado!${NC}"
    echo "Instale Docker antes de continuar"
    echo "https://docs.docker.com/get-docker/"
    exit 1
fi

# 3. Criar ambiente virtual
echo -e "${YELLOW}3. Configurando ambiente virtual...${NC}"
if [ -d "venv" ]; then
    echo -e "${BLUE}Ambiente virtual já existe, removendo...${NC}"
    rm -rf venv
fi

python3 -m venv venv
source venv/bin/activate
echo -e "${GREEN}✓ Ambiente virtual criado${NC}"

# 4. Instalar dependências
echo -e "${YELLOW}4. Instalando dependências...${NC}"
pip install --upgrade pip
pip install kafka-python flask flask-socketio
echo -e "${GREEN}✓ Dependências instaladas${NC}"

# 5. Descobrir IP local
echo -e "${YELLOW}5. Descobrindo IP local...${NC}"
LOCAL_IP=""

if [[ "$OS" == "Linux" ]]; then
    LOCAL_IP=$(hostname -I | awk '{print $1}')
elif [[ "$OS" == "MacOS" ]]; then
    LOCAL_IP=$(ifconfig | grep "inet " | grep -v "127.0.0.1" | head -1 | awk '{print $2}')
elif [[ "$OS" == "Windows" ]]; then
    LOCAL_IP=$(ipconfig | findstr "IPv4" | head -1 | awk '{print $NF}')
fi

if [ -z "$LOCAL_IP" ]; then
    echo -e "${RED}❌ Não foi possível detectar o IP automaticamente${NC}"
    echo "Digite o IP local deste computador:"
    read -r LOCAL_IP
fi

echo -e "${GREEN}✓ IP local detectado: $LOCAL_IP${NC}"
echo ""

# 6. Configurar firewall (informativo)
echo -e "${YELLOW}6. Configuração do Firewall${NC}"
echo "IMPORTANTE: Configure o firewall para permitir as portas:"
echo "  - Porta 9092 (Kafka)"
echo "  - Porta 5001 (Dashboard)"
echo ""

if [[ "$OS" == "Linux" ]]; then
    echo "Execute os comandos:"
    echo "  sudo ufw allow 9092"
    echo "  sudo ufw allow 5001"
elif [[ "$OS" == "MacOS" ]]; then
    echo "Configure no Sistema -> Segurança -> Firewall"
elif [[ "$OS" == "Windows" ]]; then
    echo "Configure no Firewall do Windows -> Regras de Entrada"
fi

echo ""
read -p "Pressione Enter após configurar o firewall..."

# 7. Iniciar Kafka
echo -e "${YELLOW}7. Iniciando Kafka...${NC}"

# Parar container anterior se existir
docker stop kafka-server 2>/dev/null || true
docker rm kafka-server 2>/dev/null || true

# Iniciar novo container
docker run -d --name kafka-server \
    -p 9092:9092 \
    -e KAFKA_ZOOKEEPER_CONNECT=localhost:2181 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://$LOCAL_IP:9092 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    apache/kafka:latest

# Aguardar Kafka inicializar
echo -e "${BLUE}Aguardando Kafka inicializar (15 segundos)...${NC}"
sleep 15

# Testar Kafka
echo -e "${YELLOW}Testando Kafka...${NC}"
if docker logs kafka-server 2>&1 | grep -q "started"; then
    echo -e "${GREEN}✓ Kafka iniciado com sucesso${NC}"
else
    echo -e "${RED}❌ Problema ao iniciar Kafka${NC}"
    echo "Logs do container:"
    docker logs kafka-server
    exit 1
fi

# 8. Criar script de inicialização
echo -e "${YELLOW}8. Criando script de inicialização...${NC}"
cat > start_dashboard.sh << EOF
#!/bin/bash
# Script para iniciar o Dashboard

echo "📊 Iniciando Dashboard..."
echo "🌐 Acesse: http://$LOCAL_IP:5001"
echo ""

source venv/bin/activate
python3 simple_dashboard.py
EOF

chmod +x start_dashboard.sh
echo -e "${GREEN}✓ Script criado: start_dashboard.sh${NC}"

# 9. Criar arquivo de configuração
echo -e "${YELLOW}9. Salvando configuração...${NC}"
cat > server_config.txt << EOF
# Configuração do Servidor
SERVER_IP=$LOCAL_IP
KAFKA_PORT=9092
DASHBOARD_PORT=5001

# URLs de acesso
KAFKA_URL=$LOCAL_IP:9092
DASHBOARD_URL=http://$LOCAL_IP:5001

# Para os computadores clientes
KAFKA_SERVER_PARAM=$LOCAL_IP:9092
EOF

echo -e "${GREEN}✓ Configuração salva em server_config.txt${NC}"

# 10. Teste final
echo -e "${YELLOW}10. Realizando teste final...${NC}"
python3 -c "
import json
from kafka import KafkaProducer
try:
    producer = KafkaProducer(
        bootstrap_servers=['$LOCAL_IP:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    producer.send('test-topic', {'message': 'test'})
    producer.flush()
    producer.close()
    print('✅ Teste do Kafka OK')
except Exception as e:
    print(f'❌ Erro no teste: {e}')
    exit(1)
" || exit 1

# Sucesso!
echo ""
echo -e "${GREEN}🎉 CONFIGURAÇÃO CONCLUÍDA COM SUCESSO!${NC}"
echo ""
echo -e "${BLUE}PRÓXIMOS PASSOS:${NC}"
echo "1. Inicie o dashboard:"
echo "   ./start_dashboard.sh"
echo ""
echo "2. Acesse o dashboard em:"
echo -e "   ${YELLOW}http://$LOCAL_IP:5001${NC}"
echo ""
echo "3. Nos outros computadores, use o IP do servidor:"
echo -e "   ${YELLOW}$LOCAL_IP:9092${NC}"
echo ""
echo -e "${BLUE}INFORMAÇÕES IMPORTANTES:${NC}"
echo "- O Kafka está rodando em: $LOCAL_IP:9092"
echo "- O Dashboard estará em: http://$LOCAL_IP:5001"
echo "- Configure os clientes com: --kafka-server $LOCAL_IP:9092"
echo ""
echo "Para parar o Kafka:"
echo "  docker stop kafka-server"
echo ""
echo "Para ver logs do Kafka:"
echo "  docker logs kafka-server"