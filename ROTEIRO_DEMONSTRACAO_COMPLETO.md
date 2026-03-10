# 🎬 Roteiro Completo - Demonstração Sistema Distribuído
**Etapa 5: Kafka + Terminais Condicionais + Multi-Computador**

---

## 📝 **Informações da Apresentação**

**Duração Estimada:** 15-20 minutos
**Computadores Necessários:** 4-6 computadores na mesma rede
**Conceitos Demonstrados:**
- Middleware distribuído (Apache Kafka)
- Comandos condicionais baseados em estado do sistema
- Algoritmos distribuídos (mutex, eleição, relógios lógicos)
- Coordenação entre processos autônomos
- Visualização em tempo real

---

## 🎯 **Estrutura da Demonstração**

### **🔴 Parte 1: Apresentação da Arquitetura (3 min)**
### **🟡 Parte 2: Inicialização do Sistema (5 min)**
### **🟢 Parte 3: Cenários Interativos (7-10 min)**
### **🔵 Parte 4: Algoritmos Distribuídos (3-5 min)**

---

## 🔴 **PARTE 1: Apresentação da Arquitetura**

### **1.1 Mostrar Slide/Diagrama:**
```
        🖥️ COMPUTADOR 1          🖥️ COMPUTADOR 2
        ┌─────────────────┐      ┌─────────────────┐
        │  ☁️ Kafka       │◄────►│ 🌤️ Weather-01   │
        │  📊 Dashboard   │      │    Terminal     │
        └─────────────────┘      └─────────────────┘
                 ▲                        ▲
                 │        REDE            │
                 │                        │
                 ▼                        ▼
        🖥️ COMPUTADOR 3          🖥️ COMPUTADOR 4
        ┌─────────────────┐      ┌─────────────────┐
        │   🚁 Drone-01   │      │  🚜 Tractor-01  │
        │     Terminal    │      │     Terminal    │
        └─────────────────┘      └─────────────────┘
```

### **1.2 Explicar Componentes (2 min):**
- **Kafka:** Middleware que conecta todos os componentes
- **Dashboard:** Visualização em tempo real de todas as comunicações
- **Weather Terminal:** Sensor que monitora condições climáticas
- **Drone Terminal:** UAV com comandos condicionais (só voa se tempo permitir)
- **Tractor Terminal:** Equipamento agrícola com operações condicionais

---

## 🟡 **PARTE 2: Inicialização do Sistema**

### **2.1 Computador 1 (Servidor) - 1 min**
**Narração:** *"Primeiro, inicializamos o servidor central com Kafka e o dashboard..."*

**Terminal:**
```bash
cd /path/to/server_package
./start_dashboard.sh
```

**Mostrar no Projetor:**
- Dashboard abrindo em http://IP:5001
- Contadores zerados
- Aguardando conexões

### **2.2 Computador 2 (Weather Station) - 1 min**
**Narração:** *"Agora conectamos a primeira estação meteorológica..."*

**Terminal:**
```bash
cd /path/to/client_package
./start_terminal.sh
```

**Mostrar no Dashboard:**
- Contador de "Weather Stations" aumenta para 1
- Mensagens de inicialização aparecem no stream

### **2.3 Computadores 3-5 (Drone e Tractors) - 2 min**
**Narração:** *"Conectamos os equipamentos de campo..."*

**Em paralelo nos terminais:**
- **Computador 3:** Drone terminal conecta
- **Computador 4:** Tractor-01 conecta
- **Computador 5:** Tractor-02 conecta

**Mostrar no Dashboard:**
- Todos os contadores aumentando
- Stream de mensagens mostrando conexões

### **2.4 Verificação do Sistema - 1 min**
**Mostrar Dashboard:**
- 1x Weather Station ativa
- 1x Drone ativo
- 2x Tractors ativos
- Stream de mensagens em tempo real

---

## 🟢 **PARTE 3: Cenários Interativos**

### **🌧️ Cenário 1: Impacto da Chuva (2-3 min)**

#### **Fase A: Condições Normais**
**Computador 3 (Drone):**
```
drone-01> weather
```
**Resultado:** Tempo limpo, sem restrições

```
drone-01> patrol Zone-North
```
**Resultado:** ✅ **PATRULHA INICIADA** - Condições favoráveis

#### **Fase B: Chuva Começa**
**Computador 2 (Weather):**
```
weather-01> set rain true
weather-01> broadcast
```

**Mostrar Dashboard:** Alerta meteorológico se propagando

**Computador 3 (Drone):**
```
drone-01> patrol Zone-South
```
**Resultado:** ❌ **OPERAÇÃO CANCELADA** - Chuva detectada!

**Computador 4 (Tractor):**
```
tractor-01> harvest Zone-A
```
**Resultado:** ❌ **COLHEITA CANCELADA** - Equipamento não opera na chuva

**Narração:** *"Vejam como a chuva automaticamente impede operações perigosas!"*

### **🌱 Cenário 2: Condições do Solo (2-3 min)**

#### **Fase A: Solo Seco**
**Computador 2 (Weather):**
```
weather-01> set rain false
weather-01> set soil_moisture 8
weather-01> broadcast
```

**Computador 4 (Tractor):**
```
tractor-01> weather
```
**Mostrar:** Solo muito seco (8% umidade)

```
tractor-01> plant Zone-B
```
**Resultado:** ❌ **PLANTIO NEGADO** - Solo inadequado (muito seco)

#### **Fase B: Solo Adequado**
**Computador 2 (Weather):**
```
weather-01> set soil_moisture 45
weather-01> broadcast
```

**Computador 4 (Tractor):**
```
tractor-01> plant Zone-B
```
**Resultado:** ✅ **PLANTIO REALIZADO** - Solo com umidade adequada

**Mostrar Dashboard:** Mensagens de decisão condicional em tempo real

### **🏭 Cenário 3: Exclusão Mútua no Silo (2-3 min)**

**Narração:** *"Agora demonstramos coordenação entre múltiplos tratores..."*

#### **Fase A: Primeiro Acesso**
**Computador 4 (Tractor-01):**
```
tractor-01> silo
```
**Resultado:** ✅ **ACESSO CONCEDIDO** - Silo disponível

**Mostrar Dashboard:** Mensagem de mutex request/grant

#### **Fase B: Tentativa Simultânea**
**Computador 5 (Tractor-02):**
```
tractor-02> silo
```
**Resultado:** ❌ **ACESSO NEGADO** - Silo ocupado por tractor-01

**Mostrar Dashboard:** Algoritmo de exclusão mútua funcionando

#### **Fase C: Liberação e Novo Acesso**
**Computador 4:** Trator-01 sai do silo automaticamente após operação

**Computador 5 (Tractor-02):**
```
tractor-02> silo
```
**Resultado:** ✅ **ACESSO CONCEDIDO** - Silo agora disponível

### **🌪️ Cenário 4: Alertas de Emergência (1-2 min)**

**Computador 2 (Weather):**
```
weather-01> alert
```
**Escolher:** Vento forte (>30 km/h)

**Mostrar:** Todos os terminais recebem alerta simultaneamente

**Computador 3 (Drone):**
```
drone-01> patrol Zone-East
```
**Resultado:** ⚠️ **ALERTA RECEBIDO** - Vento forte detectado, patrulha com restrições

---

## 🔵 **PARTE 4: Algoritmos Distribuídos**

### **4.1 Demonstrar Relógios Lógicos (1-2 min)**
**Computador 4 (Tractor-01):**
```
tractor-01> status
```
**Mostrar:** Lamport timestamp aumentando com cada operação

**Executar operações em diferentes terminais simultaneamente**
**Mostrar Dashboard:** Ordering causal das mensagens

### **4.2 Tolerância a Falhas (1-2 min)**
**Narração:** *"O que acontece se um componente falhar?"*

**Desconectar Computador 2 (Weather Station)**

**Mostrar Dashboard:**
- Contador de Weather Stations diminui
- Sistema continua operando

**Computador 3 (Drone):**
```
drone-01> weather
```
**Resultado:** Usa dados meteorológicos em cache ou padrão

**Reconectar Computador 2**
**Mostrar:** Sistema se reconecta automaticamente

### **4.3 Eleição de Líder (1 min)**
**Executar comando especial para forçar eleição:**
**Computador 4:**
```
tractor-01> elect_leader
```

**Mostrar Dashboard:** Algoritmo Bully em ação

---

## 📊 **Dashboard - Pontos de Destaque**

Durante toda a demonstração, mostrar no dashboard:

### **📈 Estatísticas em Tempo Real:**
- Contadores de componentes ativos
- Taxa de mensagens por segundo
- Latência média das comunicações

### **📨 Stream de Mensagens:**
- Todas as comunicações Kafka
- Decisões condicionais (aprovadas/negadas)
- Algoritmos distribuídos em ação

### **🎯 Destaques Visuais:**
- Mensagens de erro/cancelamento em vermelho
- Operações bem-sucedidas em verde
- Alertas em amarelo
- Algoritmos distribuídos em azul

---

## 🎭 **Script de Narração Sugerido**

### **Abertura:**
*"Vamos demonstrar um sistema distribuído real funcionando em 5 computadores conectados via Kafka. Cada computador representa um componente autônomo que toma decisões baseadas no estado compartilhado do sistema."*

### **Durante Cenário 1:**
*"Observem como a mudança climática em uma estação meteorológica automaticamente impacta operações em outros computadores. Isso demonstra comunicação assíncrona e tomada de decisão distribuída."*

### **Durante Cenário 3:**
*"Aqui vemos exclusão mútua funcionando na prática. O algoritmo de Ricart-Agrawala garante que apenas um trator acesse o silo por vez, mesmo com múltiplos pedidos simultâneos."*

### **Fechamento:**
*"O sistema demonstra coordenação real entre processos distribuídos, tolerância a falhas, e algoritmos fundamentais de sistemas distribuídos funcionando em um ambiente prático."*

---

## ✅ **Checklist Final da Demonstração**

### **Antes da Apresentação:**
- [ ] Todos os computadores conectados na mesma rede
- [ ] IPs configurados e anotados
- [ ] Firewall configurado (portas 9092, 5001)
- [ ] Servidor Kafka rodando (Computador 1)
- [ ] Dashboard acessível via navegador
- [ ] Todos os terminais conectados e funcionais

### **Durante a Apresentação:**
- [ ] Dashboard visível no projetor
- [ ] Cada cenário executado com sucesso
- [ ] Mensagens aparecendo em tempo real
- [ ] Algoritmos distribuídos demonstrados
- [ ] Tolerância a falhas testada

### **Backup/Contingência:**
- [ ] Script de simulação de mensagens pronto
- [ ] Screenshots/vídeos dos cenários principais
- [ ] Comandos escritos em cartões de apoio
- [ ] Computador extra configurado

---

## 🏆 **Resultados Esperados**

Ao final da demonstração, a audiência deve ter visto:

✅ **Comunicação distribuída real** entre múltiplos computadores
✅ **Tomada de decisão condicional** baseada em dados compartilhados
✅ **Algoritmos distribuídos clássicos** funcionando na prática
✅ **Middleware Kafka** coordenando componentes heterogêneos
✅ **Tolerância a falhas** com reconexão automática
✅ **Visualização em tempo real** de todas as operações
✅ **Escalabilidade** (fácil adicionar mais componentes)

**🎯 Demonstração perfeita para disciplinas de Sistemas Distribuídos, Middleware, ou Arquiteturas Distribuídas!**