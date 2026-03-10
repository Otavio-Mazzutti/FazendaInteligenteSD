# 🎯 Demonstração Completa - Sistema Distribuído

## 📋 Setup Inicial

### Computador 1 (Servidor):
1. Baixar: `servidor_kafka_dashboard.tar.gz`
2. Extrair e executar: `./setup_server.sh`
3. Anotar o IP mostrado (ex: 192.168.1.100)

### Computadores 2-6 (Clientes):
1. Baixar: `cliente_terminais.tar.gz`
2. Extrair em cada computador
3. Executar setup específico:

**Computador 2 (Estação Meteorológica):**
`./setup_client.sh weather weather-01`

**Computador 3 (Drone):**
`./setup_client.sh drone drone-01`

**Computador 4 (Trator 1):**
`./setup_client.sh tractor tractor-01`

**Computador 5 (Trator 2):**
`./setup_client.sh tractor tractor-02`

## 🎭 Cenários de Demonstração

### Cenário 1: Chuva Impede Operações
1. **Estação Meteorológica**: `set rain true` → `broadcast`
2. **Drone**: `patrol Zone-A` → ❌ CANCELADO
3. **Trator**: `harvest Zone-B` → ❌ CANCELADO
4. **Dashboard**: Mostra cancelamentos em tempo real

### Cenário 2: Solo Inadequado
1. **Estação**: `set soil_moisture 5` → `broadcast`
2. **Trator**: `plant Zone-C` → ❌ Solo muito seco
3. **Estação**: `set soil_moisture 50` → `broadcast`
4. **Trator**: `plant Zone-C` → ✅ Solo adequado

### Cenário 3: Exclusão Mútua
1. **Trator-01**: `silo` → ✅ Acesso concedido
2. **Trator-02**: `silo` → ❌ Acesso negado
3. **Dashboard**: Mostra coordenação mutex

### Cenário 4: Alertas Meteorológicos
1. **Estação**: `alert` → Escolher tipo
2. **Todos os terminais**: Recebem alerta
3. **Operações**: Adaptam comportamento

## 📊 Visualização
- Dashboard: http://IP_SERVIDOR:5001
- Mostra todas as comunicações em tempo real
- Contadores de componentes ativos
- Stream de mensagens Kafka

## 🎉 Resultado
Sistema demonstra coordenação distribuída real entre 5-6 computadores!
