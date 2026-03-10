#!/bin/bash
# 📦 Script para criar pacotes de distribuição mínimos
# Sistema Distribuído de Plantação - Etapa 5

set -e

echo "📦 CRIANDO PACOTES DE DISTRIBUIÇÃO"
echo "=================================="
echo ""

# Cores
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Limpar pacotes anteriores
echo -e "${YELLOW}Limpando pacotes anteriores...${NC}"
rm -rf server_package client_package *.zip *.tar.gz

# 1. PACOTE DO SERVIDOR
echo -e "${YELLOW}1. Criando pacote do servidor...${NC}"
mkdir -p server_package

# Arquivos do servidor
cp ../simple_dashboard.py server_package/
cp ../setup_scripts/setup_server.sh server_package/
chmod +x server_package/setup_server.sh

# Requirements específico para servidor
cat > server_package/requirements.txt << EOF
# Servidor - Kafka + Dashboard
kafka-python==2.0.2
flask==2.3.0
flask-socketio==5.3.0
EOF

# README do servidor
cat > server_package/README_SERVER.md << EOF
# 🖥️ Pacote do Servidor (Computador 1)

## O que este pacote contém:
- Kafka Server (via Docker)
- Dashboard Web em tempo real
- Script de configuração automática

## Como usar:
1. Certifique-se que Docker está instalado
2. Execute: \`./setup_server.sh\`
3. Siga as instruções na tela
4. Acesse o dashboard no IP mostrado

## Portas utilizadas:
- 9092: Kafka
- 5001: Dashboard Web

## Após a configuração:
- Dashboard: http://SEU_IP:5001
- Informe o IP (SEU_IP) para os outros computadores
EOF

echo -e "${GREEN}✓ Pacote do servidor criado${NC}"

# 2. PACOTE DO CLIENTE
echo -e "${YELLOW}2. Criando pacote do cliente...${NC}"
mkdir -p client_package

# Diretórios necessários
mkdir -p client_package/interactive
mkdir -p client_package/core
mkdir -p client_package/shared
mkdir -p client_package/kafkalib

# Copiar arquivos dos terminais
cp ../interactive/*.py client_package/interactive/

# Copiar dependências necessárias
cp -r ../core/* client_package/core/
cp -r ../shared/* client_package/shared/
cp -r ../kafkalib/* client_package/kafkalib/

# Script de setup
cp ../setup_scripts/setup_client.sh client_package/
chmod +x client_package/setup_client.sh

# Requirements específico para cliente
cat > client_package/requirements.txt << EOF
# Cliente - Apenas Kafka
kafka-python==2.0.2
EOF

# README do cliente
cat > client_package/README_CLIENT.md << EOF
# 💻 Pacote do Cliente (Computadores 2-6)

## O que este pacote contém:
- Terminais interativos (drone, tractor, weather)
- Algoritmos distribuídos (mutex, election, clocks)
- Script de configuração automática

## Como usar:
1. Execute: \`./setup_client.sh TIPO ID\`
   Exemplos:
   - \`./setup_client.sh drone drone-01\`
   - \`./setup_client.sh tractor tractor-01\`
   - \`./setup_client.sh weather weather-01\`

2. Informe o IP do servidor quando solicitado

3. Execute: \`./start_terminal.sh\`

## Tipos de terminal:
- **drone**: Patrulhamento aéreo, pouso, escaneamento
- **tractor**: Plantio, colheita, acesso ao silo
- **weather**: Dados meteorológicos, previsões, alertas

## Comandos principais por terminal:
### Drone:
- \`patrol [zona]\` - Patrulha se não estiver chovendo
- \`scan [zona]\` - Escaneamento se visibilidade boa
- \`land\` - Solicita pouso
- \`emergency\` - Procedimento de emergência

### Trator:
- \`plant [zona]\` - Planta se solo adequado
- \`harvest [zona]\` - Colhe se não estiver chovendo
- \`silo\` - Acesso exclusivo ao silo
- \`fuel\` - Verifica combustível

### Estação Meteorológica:
- \`weather\` - Dados completos
- \`forecast [horas]\` - Previsão do tempo
- \`alert\` - Emite alerta manual
- \`set [param] [valor]\` - Simula mudanças
- \`broadcast\` - Transmite dados imediatamente
EOF

echo -e "${GREEN}✓ Pacote do cliente criado${NC}"

# 3. CRIAR ARQUIVOS COMPACTADOS
echo -e "${YELLOW}3. Compactando pacotes...${NC}"

# Servidor
tar -czf servidor_kafka_dashboard.tar.gz server_package/
zip -r servidor_kafka_dashboard.zip server_package/ > /dev/null

# Cliente
tar -czf cliente_terminais.tar.gz client_package/
zip -r cliente_terminais.zip client_package/ > /dev/null

echo -e "${GREEN}✓ Pacotes compactados criados${NC}"

# 4. CRIAR SCRIPT DE DEMONSTRAÇÃO
echo -e "${YELLOW}4. Criando script de demonstração...${NC}"

cat > demonstracao_completa.md << EOF
# 🎯 Demonstração Completa - Sistema Distribuído

## 📋 Setup Inicial

### Computador 1 (Servidor):
1. Baixar: \`servidor_kafka_dashboard.tar.gz\`
2. Extrair e executar: \`./setup_server.sh\`
3. Anotar o IP mostrado (ex: 192.168.1.100)

### Computadores 2-6 (Clientes):
1. Baixar: \`cliente_terminais.tar.gz\`
2. Extrair em cada computador
3. Executar setup específico:

**Computador 2 (Estação Meteorológica):**
\`./setup_client.sh weather weather-01\`

**Computador 3 (Drone):**
\`./setup_client.sh drone drone-01\`

**Computador 4 (Trator 1):**
\`./setup_client.sh tractor tractor-01\`

**Computador 5 (Trator 2):**
\`./setup_client.sh tractor tractor-02\`

## 🎭 Cenários de Demonstração

### Cenário 1: Chuva Impede Operações
1. **Estação Meteorológica**: \`set rain true\` → \`broadcast\`
2. **Drone**: \`patrol Zone-A\` → ❌ CANCELADO
3. **Trator**: \`harvest Zone-B\` → ❌ CANCELADO
4. **Dashboard**: Mostra cancelamentos em tempo real

### Cenário 2: Solo Inadequado
1. **Estação**: \`set soil_moisture 5\` → \`broadcast\`
2. **Trator**: \`plant Zone-C\` → ❌ Solo muito seco
3. **Estação**: \`set soil_moisture 50\` → \`broadcast\`
4. **Trator**: \`plant Zone-C\` → ✅ Solo adequado

### Cenário 3: Exclusão Mútua
1. **Trator-01**: \`silo\` → ✅ Acesso concedido
2. **Trator-02**: \`silo\` → ❌ Acesso negado
3. **Dashboard**: Mostra coordenação mutex

### Cenário 4: Alertas Meteorológicos
1. **Estação**: \`alert\` → Escolher tipo
2. **Todos os terminais**: Recebem alerta
3. **Operações**: Adaptam comportamento

## 📊 Visualização
- Dashboard: http://IP_SERVIDOR:5001
- Mostra todas as comunicações em tempo real
- Contadores de componentes ativos
- Stream de mensagens Kafka

## 🎉 Resultado
Sistema demonstra coordenação distribuída real entre 5-6 computadores!
EOF

echo -e "${GREEN}✓ Documentação de demonstração criada${NC}"

# 5. CRIAR LISTA DE VERIFICAÇÃO
cat > checklist_distribuicao.md << EOF
# ✅ Checklist de Distribuição

## Antes da Demonstração:

### Preparação da Rede:
- [ ] Todos os computadores na mesma rede
- [ ] Firewalls configurados (portas 9092, 5001)
- [ ] IPs dos computadores anotados

### Computador 1 (Servidor):
- [ ] Docker instalado e rodando
- [ ] Python 3.7+ instalado
- [ ] Pacote \`servidor_kafka_dashboard.tar.gz\` baixado
- [ ] \`./setup_server.sh\` executado com sucesso
- [ ] IP do servidor anotado
- [ ] Dashboard acessível via navegador

### Computador 2 (Weather-01):
- [ ] Python 3.7+ instalado
- [ ] Pacote \`cliente_terminais.tar.gz\` baixado
- [ ] \`./setup_client.sh weather weather-01\` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: \`./start_terminal.sh\`

### Computador 3 (Drone-01):
- [ ] Python 3.7+ instalado
- [ ] Pacote \`cliente_terminais.tar.gz\` baixado
- [ ] \`./setup_client.sh drone drone-01\` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: \`./start_terminal.sh\`

### Computador 4 (Tractor-01):
- [ ] Python 3.7+ instalado
- [ ] Pacote \`cliente_terminais.tar.gz\` baixado
- [ ] \`./setup_client.sh tractor tractor-01\` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: \`./start_terminal.sh\`

### Computador 5 (Tractor-02):
- [ ] Python 3.7+ instalado
- [ ] Pacote \`cliente_terminais.tar.gz\` baixado
- [ ] \`./setup_client.sh tractor tractor-02\` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: \`./start_terminal.sh\`

## Durante a Demonstração:

### Ordem de Inicialização:
1. [ ] Computador 1: Dashboard rodando
2. [ ] Computador 2: Weather terminal ativo
3. [ ] Computador 3: Drone terminal ativo
4. [ ] Computador 4: Tractor-01 terminal ativo
5. [ ] Computador 5: Tractor-02 terminal ativo

### Cenários a Demonstrar:
- [ ] Cenário 1: Chuva impede operações
- [ ] Cenário 2: Condições de solo
- [ ] Cenário 3: Exclusão mútua no silo
- [ ] Cenário 4: Alertas meteorológicos

### Verificações Finais:
- [ ] Dashboard mostra mensagens em tempo real
- [ ] Comandos condicionais funcionam corretamente
- [ ] Algoritmos distribuídos operando
- [ ] Sistema tolerante a falhas (teste desconectar um terminal)

## Troubleshooting Rápido:

### "Connection refused":
- Verificar IP do servidor
- Testar: \`telnet IP_SERVIDOR 9092\`
- Verificar firewall

### "Import errors":
- Verificar estrutura de diretórios
- Reinstalar: \`pip install kafka-python\`

### Dashboard não carrega:
- Verificar: http://IP_SERVIDOR:5001 (não localhost!)
- Verificar firewall porta 5001

### Terminais não respondem:
- Verificar logs do Kafka: \`docker logs kafka-server\`
- Testar conectividade: \`./test_connection.sh\`
EOF

# 6. RESUMO
echo ""
echo -e "${GREEN}📦 PACOTES CRIADOS COM SUCESSO!${NC}"
echo ""
echo -e "${BLUE}Arquivos gerados:${NC}"
echo "  📁 server_package/ - Arquivos do servidor"
echo "  📁 client_package/ - Arquivos dos clientes"
echo "  📦 servidor_kafka_dashboard.tar.gz"
echo "  📦 servidor_kafka_dashboard.zip"
echo "  📦 cliente_terminais.tar.gz"
echo "  📦 cliente_terminais.zip"
echo "  📄 demonstracao_completa.md"
echo "  ✅ checklist_distribuicao.md"
echo ""
echo -e "${YELLOW}Distribuição:${NC}"
echo "  • Servidor: servidor_kafka_dashboard.tar.gz"
echo "  • Clientes: cliente_terminais.tar.gz"
echo ""
echo -e "${GREEN}✅ Sistema pronto para distribuição em múltiplos computadores!${NC}"