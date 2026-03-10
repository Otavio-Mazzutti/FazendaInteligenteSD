# 🎯 Terminais Interativos - Sistema Distribuído Etapa 5

## 📋 Visão Geral

Sistema de terminais interativos com comandos condicionais que demonstram integração via Kafka entre componentes distribuídos. Cada terminal representa um "computador" diferente operando de forma autônoma mas coordenada.

## 🖥️ Terminais Disponíveis

### 🚁 Terminal do Drone (`drone_terminal.py`)
**Comandos Condicionais Principais:**
- `patrol [zona]` - Patrulha APENAS se não estiver chovendo
- `scan [zona]` - Escaneia APENAS se visibilidade boa (sem chuva/névoa)
- `land` - Pousa APENAS se landing pad disponível
- `emergency` - Procedimento de emergência

**Dependências:**
- Consulta estações meteorológicas via Kafka
- Verifica status de outros drones
- Coordena uso do landing pad

### 🚜 Terminal do Trator (`tractor_terminal.py`)
**Comandos Condicionais Principais:**
- `plant [zona]` - Planta APENAS se solo adequado (umidade 15-80%)
- `harvest [zona]` - Colhe APENAS se não estiver chovendo
- `silo` - Acessa silo APENAS se disponível (exclusão mútua)
- `fuel` - Verifica combustível

**Dependências:**
- Consulta dados de solo via estações meteorológicas
- Sistema de exclusão mútua para silo
- Coordena com outros tratores

### 🌤️ Terminal da Estação Meteorológica (`weather_terminal.py`)
**Comandos Principais:**
- `weather` - Mostra dados atuais completos
- `forecast [horas]` - Gera previsão meteorológica
- `alert` - Emite alerta meteorológico manual
- `set [param] [valor]` - Simula mudanças climáticas
- `broadcast` - Transmite dados imediatamente

**Características:**
- Transmissão automática de dados a cada 30s
- Responde a consultas de outros sistemas
- Gera alertas automáticos baseados em thresholds

## 🚀 Como Executar (Simulando 4+ Computadores)

### 1️⃣ Terminal 1: Kafka + Dashboard
```bash
# Iniciar Kafka
docker run --name kafka-demo -p 9092:9092 apache/kafka:latest

# Em outra aba: Dashboard
cd /path/to/projeto
source test_env/bin/activate
python3 simple_dashboard.py
# Acesse: http://localhost:5001
```

### 2️⃣ Terminal 2: Estação Meteorológica
```bash
cd /path/to/projeto/interactive
source ../test_env/bin/activate
python3 weather_terminal.py --id weather-01 --location "North-Field"

# Comandos para testar:
weather              # Ver dados atuais
set temp 35          # Simular temperatura alta
alert                # Emitir alerta manual
forecast 12          # Previsão 12 horas
```

### 3️⃣ Terminal 3: Drone
```bash
cd /path/to/projeto/interactive
source ../test_env/bin/activate
python3 drone_terminal.py --id drone-01

# Comandos para testar:
weather              # Ver condições meteorológicas
patrol Zone-North    # Tentar patrulhar (verifica chuva)
scan Zone-A          # Tentar escanear (verifica visibilidade)
land                 # Solicitar pouso
emergency            # Emergência
```

### 4️⃣ Terminal 4: Trator
```bash
cd /path/to/projeto/interactive
source ../test_env/bin/activate
python3 tractor_terminal.py --id tractor-01

# Comandos para testar:
weather              # Ver condições de solo
plant Zone-A         # Tentar plantar (verifica solo)
harvest Zone-B       # Tentar colher (verifica chuva)
silo                 # Acessar silo (exclusão mútua)
```

### 5️⃣ Terminal 5: Segundo Trator (Opcional)
```bash
cd /path/to/projeto/interactive
source ../test_env/bin/activate
python3 tractor_terminal.py --id tractor-02

# Teste exclusão mútua:
silo                 # Tentar acessar silo simultaneamente
```

## 🎭 Cenários de Demonstração

### 🌧️ Cenário 1: Chuva Impede Operações
1. **Terminal Meteorológico**: `set rain true` (simular chuva)
2. **Terminal Drone**: `patrol Zone-North` ❌ **CANCELADO** - Chuva detectada
3. **Terminal Trator**: `harvest Zone-A` ❌ **CANCELADO** - Chuva detectada
4. **Dashboard**: Mostra alertas meteorológicos em tempo real

### 🌱 Cenário 2: Condições de Solo
1. **Terminal Meteorológico**: `set soil_moisture 10` (solo seco)
2. **Terminal Trator**: `plant Zone-B` ❌ **CANCELADO** - Solo muito seco
3. **Terminal Meteorológico**: `set soil_moisture 50` (solo ideal)
4. **Terminal Trator**: `plant Zone-B` ✅ **SUCESSO** - Solo adequado

### 🏭 Cenário 3: Exclusão Mútua no Silo
1. **Terminal Trator-01**: `silo` ✅ **ACESSO CONCEDIDO**
2. **Terminal Trator-02**: `silo` ❌ **ACESSO NEGADO** - Ocupado
3. **Terminal Trator-01**: Finaliza uso
4. **Terminal Trator-02**: `silo` ✅ **ACESSO CONCEDIDO**

### 🌪️ Cenário 4: Alertas Meteorológicos
1. **Terminal Meteorológico**: `alert` → Escolher "Vento forte"
2. **Terminal Drone**: `patrol Zone-C` ⚠️ **ALERTA** - Vento detectado
3. **Dashboard**: Alerta aparece em tempo real
4. **Todos os terminais**: Recebem notificação do alerta

## 📊 Monitoramento em Tempo Real

O **Dashboard Web** (http://localhost:5001) mostra:
- 📨 **Stream de Mensagens**: Todas as comunicações Kafka
- 📊 **Componentes Ativos**: Contadores de tratores, drones, sensores
- ⚡ **Atividade em Tempo Real**: Updates instantâneos via WebSocket
- 🎯 **Comandos Condicionais**: Veja as decisões sendo tomadas

## 💡 Características Técnicas

### 🔄 Comunicação Assíncrona via Kafka
- **Topics**: `plantation.events`, `plantation.commands`, `plantation.weather`
- **Producers**: Cada terminal envia mensagens
- **Consumers**: Cada terminal monitora mensagens relevantes
- **Real-time**: Dashboard consome todas as mensagens

### 🧠 Lógica Condicional Distribuída
- **Drone**: Consulta meteorologia antes de voar
- **Trator**: Consulta solo antes de plantar, clima antes de colher
- **Estação**: Monitora thresholds e gera alertas automáticos

### 🔐 Algoritmos Distribuídos (da Etapa 4)
- **Exclusão Mútua**: Ricart-Agrawala para silo
- **Eleição de Líder**: Bully algorithm
- **Relógios Lógicos**: Lamport e Vector clocks
- **Ordenação Causal**: Happened-before relationships

## 🎯 Demonstrações Didáticas

### Para Apresentação:
1. **Abrir 5 terminais** lado a lado
2. **Mostrar dashboard** em projetor
3. **Executar cenários** em sequência
4. **Demonstrar comunicação** assíncrona
5. **Mostrar tomada de decisão** distribuída

### Para Avaliação:
- Cada terminal pode rodar em **computador diferente** (alterar `--kafka-server IP`)
- **Tolerância a falhas**: Pare um terminal e veja os outros continuarem
- **Escalabilidade**: Adicione mais drones/tratores com IDs diferentes
- **Algoritmos distribuídos**: Funcionalidades da Etapa 4 integradas

## 📝 Comandos Rápidos

```bash
# Terminal Meteorológico - Simular diferentes condições
set temp 40          # Temperatura alta
set humidity 95      # Umidade alta (névoa)
set wind_speed 35    # Vento forte
set soil_moisture 5  # Solo seco
set rain true        # Chuva

# Terminal Drone - Operações condicionais
weather              # Consultar condições
patrol Zone-A        # Patrulhar (se tempo permitir)
scan Zone-B          # Escanear (se visibilidade boa)
land                 # Pousar (se landing pad livre)
emergency            # Emergência

# Terminal Trator - Operações agrícolas
weather              # Ver solo e clima
plant Zone-C         # Plantar (se solo adequado)
harvest Zone-D       # Colher (se sem chuva)
silo                 # Acessar silo (exclusão mútua)
fuel                 # Verificar combustível
```

## 🎉 Resultado Esperado

Sistema demonstra:
- ✅ **Comunicação distribuída** via Kafka
- ✅ **Tomada de decisão condicional** baseada em dados do sistema
- ✅ **Coordenação entre componentes** autônomos
- ✅ **Visualização em tempo real** das operações
- ✅ **Algoritmos distribuídos** funcionando na prática
- ✅ **Escalabilidade** para múltiplos computadores

**Ideal para demonstrar conceitos de sistemas distribuídos de forma visual e interativa!** 🚀