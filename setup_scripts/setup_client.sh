#!/bin/bash
# 💻 Setup Script para Computadores Cliente (Terminais)
# Sistema Distribuído de Plantação - Etapa 5

set -e  # Para em caso de erro

echo "🎯 CONFIGURAÇÃO DO TERMINAL CLIENTE"
echo "=================================="
echo ""

# Cores para output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Verificar argumentos
if [ $# -ne 2 ]; then
    echo -e "${RED}Uso: $0 <tipo_terminal> <id_terminal>${NC}"
    echo ""
    echo "Tipos de terminal:"
    echo "  drone    - Terminal de Drone (ex: drone-01)"
    echo "  tractor  - Terminal de Trator (ex: tractor-01)"
    echo "  weather  - Terminal de Estação Meteorológica (ex: weather-01)"
    echo ""
    echo "Exemplos:"
    echo "  $0 drone drone-01"
    echo "  $0 tractor tractor-01"
    echo "  $0 weather weather-01"
    exit 1
fi

TERMINAL_TYPE="$1"
TERMINAL_ID="$2"

# Validar tipo de terminal
case $TERMINAL_TYPE in
    "drone"|"tractor"|"weather")
        ;;
    *)
        echo -e "${RED}❌ Tipo de terminal inválido: $TERMINAL_TYPE${NC}"
        echo "Use: drone, tractor ou weather"
        exit 1
        ;;
esac

echo -e "${BLUE}Configurando terminal: $TERMINAL_TYPE ($TERMINAL_ID)${NC}"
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

# 2. Solicitar IP do servidor
echo -e "${YELLOW}2. Configuração do Servidor Kafka${NC}"
echo "Digite o IP do computador servidor (Computador 1):"
echo "Exemplo: 192.168.1.100"
read -r SERVER_IP

if [ -z "$SERVER_IP" ]; then
    echo -e "${RED}❌ IP do servidor é obrigatório!${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Servidor configurado: $SERVER_IP:9092${NC}"

# 3. Testar conectividade
echo -e "${YELLOW}3. Testando conectividade com o servidor...${NC}"
if command -v telnet &> /dev/null; then
    if timeout 5 telnet "$SERVER_IP" 9092 &> /dev/null; then
        echo -e "${GREEN}✓ Conectividade OK${NC}"
    else
        echo -e "${RED}❌ Não foi possível conectar ao servidor${NC}"
        echo "Verifique:"
        echo "  - IP do servidor está correto"
        echo "  - Servidor está ligado e rodando Kafka"
        echo "  - Firewall permite conexão na porta 9092"
        echo ""
        read -p "Deseja continuar mesmo assim? (y/N): " continue_setup
        if [[ ! "$continue_setup" =~ ^[Yy]$ ]]; then
            exit 1
        fi
    fi
else
    echo -e "${BLUE}Telnet não disponível, pulando teste de conectividade${NC}"
fi

# 4. Criar ambiente virtual
echo -e "${YELLOW}4. Configurando ambiente virtual...${NC}"
if [ -d "venv" ]; then
    echo -e "${BLUE}Ambiente virtual já existe, removendo...${NC}"
    rm -rf venv
fi

python3 -m venv venv
source venv/bin/activate
echo -e "${GREEN}✓ Ambiente virtual criado${NC}"

# 5. Instalar dependências
echo -e "${YELLOW}5. Instalando dependências...${NC}"
pip install --upgrade pip
pip install kafka-python
echo -e "${GREEN}✓ Dependências instaladas${NC}"

# 6. Verificar arquivos necessários
echo -e "${YELLOW}6. Verificando arquivos do terminal...${NC}"

TERMINAL_FILE="interactive/${TERMINAL_TYPE}_terminal.py"
if [ ! -f "$TERMINAL_FILE" ]; then
    echo -e "${RED}❌ Arquivo não encontrado: $TERMINAL_FILE${NC}"
    echo "Certifique-se de copiar os arquivos corretos para este computador"
    exit 1
fi

# Verificar diretórios de dependências
for dir in "core" "shared" "kafkalib"; do
    if [ ! -d "$dir" ]; then
        echo -e "${RED}❌ Diretório não encontrado: $dir${NC}"
        echo "Certifique-se de copiar os diretórios necessários para este computador"
        exit 1
    fi
done

echo -e "${GREEN}✓ Todos os arquivos necessários estão presentes${NC}"

# 7. Teste de conectividade Kafka
echo -e "${YELLOW}7. Testando conexão com Kafka...${NC}"
python3 -c "
import json
from kafka import KafkaProducer
try:
    producer = KafkaProducer(
        bootstrap_servers=['$SERVER_IP:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8'),
        request_timeout_ms=10000
    )
    producer.send('test-topic', {'test': 'connection'})
    producer.flush()
    producer.close()
    print('✅ Conexão com Kafka OK')
except Exception as e:
    print(f'❌ Erro na conexão: {e}')
    exit(1)
" || {
    echo -e "${RED}❌ Falha na conexão com Kafka${NC}"
    echo "Verifique se o servidor está funcionando"
    exit 1
}

# 8. Criar script de inicialização
echo -e "${YELLOW}8. Criando script de inicialização...${NC}"

# Parâmetros específicos por tipo
case $TERMINAL_TYPE in
    "weather")
        EXTRA_PARAMS="--location \"Field-$TERMINAL_ID\""
        ;;
    *)
        EXTRA_PARAMS=""
        ;;
esac

cat > start_terminal.sh << EOF
#!/bin/bash
# Script para iniciar o terminal $TERMINAL_TYPE

echo "🎯 Iniciando Terminal: $TERMINAL_TYPE ($TERMINAL_ID)"
echo "📡 Servidor: $SERVER_IP:9092"
echo ""

source venv/bin/activate
python3 interactive/${TERMINAL_TYPE}_terminal.py \\
    --id $TERMINAL_ID \\
    --kafka-server $SERVER_IP:9092 \\
    $EXTRA_PARAMS
EOF

chmod +x start_terminal.sh
echo -e "${GREEN}✓ Script criado: start_terminal.sh${NC}"

# 9. Criar arquivo de configuração
echo -e "${YELLOW}9. Salvando configuração...${NC}"
cat > client_config.txt << EOF
# Configuração do Cliente
TERMINAL_TYPE=$TERMINAL_TYPE
TERMINAL_ID=$TERMINAL_ID
SERVER_IP=$SERVER_IP
KAFKA_SERVER=$SERVER_IP:9092

# Comando para iniciar
COMMAND=./start_terminal.sh

# Comando manual
MANUAL_COMMAND=python3 interactive/${TERMINAL_TYPE}_terminal.py --id $TERMINAL_ID --kafka-server $SERVER_IP:9092 $EXTRA_PARAMS
EOF

echo -e "${GREEN}✓ Configuração salva em client_config.txt${NC}"

# 10. Criar script de teste de conectividade
cat > test_connection.sh << EOF
#!/bin/bash
# Teste de conectividade com o servidor

echo "🔍 Testando conectividade..."
echo "Servidor: $SERVER_IP:9092"
echo ""

source venv/bin/activate
python3 -c "
import json
from kafka import KafkaProducer, KafkaConsumer
from datetime import datetime

print('📡 Testando Producer...')
try:
    producer = KafkaProducer(
        bootstrap_servers=['$SERVER_IP:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8'),
        request_timeout_ms=5000
    )

    test_msg = {
        'sender_id': '$TERMINAL_ID',
        'action': 'CONNECTION_TEST',
        'timestamp': datetime.now().isoformat()
    }

    producer.send('plantation.events', test_msg)
    producer.flush()
    producer.close()
    print('✅ Producer OK')

except Exception as e:
    print(f'❌ Producer falhou: {e}')
    exit(1)

print('📨 Testando Consumer...')
try:
    consumer = KafkaConsumer(
        'plantation.events',
        bootstrap_servers=['$SERVER_IP:9092'],
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=3000
    )
    print('✅ Consumer OK')
    consumer.close()

except Exception as e:
    print(f'❌ Consumer falhou: {e}')
    exit(1)

print('\\n🎉 Conectividade OK! Terminal pronto para uso.')
"
EOF

chmod +x test_connection.sh

# Sucesso!
echo ""
echo -e "${GREEN}🎉 CONFIGURAÇÃO CONCLUÍDA COM SUCESSO!${NC}"
echo ""
echo -e "${BLUE}TERMINAL CONFIGURADO:${NC}"
echo "  Tipo: $TERMINAL_TYPE"
echo "  ID: $TERMINAL_ID"
echo "  Servidor: $SERVER_IP:9092"
echo ""
echo -e "${BLUE}PRÓXIMOS PASSOS:${NC}"
echo "1. Teste a conectividade:"
echo "   ./test_connection.sh"
echo ""
echo "2. Inicie o terminal:"
echo "   ./start_terminal.sh"
echo ""
echo -e "${BLUE}COMANDOS DISPONÍVEIS NO TERMINAL:${NC}"
case $TERMINAL_TYPE in
    "drone")
        echo "  • weather  - Ver condições meteorológicas"
        echo "  • patrol [zona] - Patrulhar (se tempo permitir)"
        echo "  • scan [zona] - Escanear (se visibilidade boa)"
        echo "  • land - Solicitar pouso"
        echo "  • emergency - Procedimento de emergência"
        ;;
    "tractor")
        echo "  • weather - Ver condições de solo"
        echo "  • plant [zona] - Plantar (se solo adequado)"
        echo "  • harvest [zona] - Colher (se sem chuva)"
        echo "  • silo - Acessar silo (exclusão mútua)"
        echo "  • fuel - Verificar combustível"
        ;;
    "weather")
        echo "  • weather - Dados meteorológicos completos"
        echo "  • forecast [horas] - Previsão meteorológica"
        echo "  • alert - Emitir alerta manual"
        echo "  • set [param] [valor] - Simular mudanças climáticas"
        echo "  • broadcast - Transmitir dados imediatamente"
        ;;
esac
echo ""
echo -e "${YELLOW}Acesse o dashboard em: http://$SERVER_IP:5001${NC}"