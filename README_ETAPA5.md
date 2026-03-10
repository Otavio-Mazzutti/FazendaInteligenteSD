# Etapa 5 - Middleware Kafka + Sistema Distribuído

## 🌱 Sistema de Plantação Distribuída com Apache Kafka

Este projeto implementa um **sistema distribuído real** usando **Apache Kafka** como middleware, demonstrando conceitos fundamentais de sistemas distribuídos em um ambiente prático e visual.

---

## 🎯 **Objetivo da Etapa 5**

Integrar **Apache Kafka** como middleware no sistema de plantação, distribuindo os componentes em **containers separados** simulando **computadores diferentes**, mantendo todos os **algoritmos fundamentais da Etapa 4**.

### ✅ **Funcionalidades Implementadas**

- **🔧 Middleware Kafka**: Substituição do MessageRouter centralizado
- **🐳 Distribuição em Containers**: 6+ containers simulando computadores
- **🖥️ Dashboard Web Visual**: Interface em tempo real
- **💧 Novo Componente**: Sistema de Pivô para irrigação
- **🌐 Comunicação Distribuída**: Kafka Topics para diferentes tipos de mensagem
- **📊 Monitoramento**: Logs, métricas e visualização em tempo real

---

## 🏗️ **Arquitetura do Sistema**

```
┌─────────────────────────────────────────────────────────────────┐
│                     APACHE KAFKA CLUSTER                       │
│                    (Middleware Central)                        │
└─────────────────┬───────────────────────────────────────────────┘
                  │
     ┌────────────┼────────────┐
     │            │            │
┌────▼───┐  ┌────▼───┐  ┌─────▼────┐  ┌────────────┐  ┌──────────┐
│Trator-1│  │Trator-2│  │ Drone-01 │  │ Pivô-01    │  │Sensor-01 │
│(Norte) │  │ (Sul)  │  │(Monitora)│  │(Irrigação) │  │(Meteoro) │
└────────┘  └────────┘  └──────────┘  └────────────┘  └──────────┘
     │            │            │             │             │
     └────────────┼────────────┼─────────────┼─────────────┘
                  │            │             │
              ┌───▼────────────▼─────────────▼───┐
              │     Dashboard Web (Centro)      │
              │     http://localhost:5000       │
              └─────────────────────────────────┘
```

### 🔧 **Componentes Distribuídos**

| Container | Função | "Computador" Simulado | Algoritmos |
|-----------|--------|----------------------|-----------|
| `tractor-01` | Operações agrícolas | Fazenda Norte | Lamport, Vector, Mutex, Election |
| `tractor-02` | Operações agrícolas | Fazenda Sul | Lamport, Vector, Mutex, Election |
| `drone-01` | Monitoramento aéreo | Torre de Controle | Lamport, Vector, Mutex, Election |
| `pivot-01` | Sistema de irrigação | Casa de Bombas | Lamport, Vector, Mutex, Election |
| `sensor-01` | Estação meteorológica | Campo Norte | Lamport, Vector, Election |
| `dashboard` | Interface visual | Centro de Controle | Kafka Consumer |
| `kafka` | Middleware de mensagens | Servidor Central | - |

---

## 🚀 **Como Executar**

### **Pré-requisitos**

```bash
# Instalar Docker
curl -fsSL https://get.docker.com -o get-docker.sh
sh get-docker.sh

# Instalar Docker Compose
sudo curl -L "https://github.com/docker/compose/releases/download/v2.20.0/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
sudo chmod +x /usr/local/bin/docker-compose
```

### **Execução Completa (Recomendado)**

```bash
# 1. Clonar/acessar o projeto
cd /caminho/para/codigo

# 2. Iniciar sistema distribuído completo
./deploy/scripts/start-demo.sh

# 3. Acessar interfaces
# Dashboard: http://localhost:5000
# Kafka UI: http://localhost:8080

# 4. Para parar o sistema
./deploy/scripts/stop-demo.sh
```

### **Execução Manual (Docker Compose)**

```bash
# Navegar para o diretório
cd codigo/

# Construir e iniciar
docker-compose -f deploy/docker-compose.yml up --build

# Parar e limpar
docker-compose -f deploy/docker-compose.yml down --volumes
```

---

## 📊 **Interface Web (Dashboard)**

Acesse **http://localhost:5000** para ver:

### 🎮 **Funcionalidades do Dashboard**

- **📈 Overview do Sistema**: Componentes ativos, mensagens, uptime
- **🖥️ Status dos Componentes**: Estado, métricas, líder atual
- **📱 Comunicação em Tempo Real**: Log de mensagens Kafka
- **⏰ Relógios Lógicos**: Lamport e Vetorial em tempo real
- **🔒 Algoritmos Distribuídos**: Visualização de Mutex e Elections
- **📊 Gráficos**: Métricas de performance e atividade

### 🌐 **WebSocket Updates**

O dashboard atualiza automaticamente via WebSocket, mostrando:
- Mudanças de estado dos componentes
- Fluxo de mensagens Kafka
- Progresso dos algoritmos (mutex, eleição)
- Estatísticas em tempo real

---

## 🔄 **Kafka Integration**

### **📥 Topics Kafka**

| Tópico | Função | Componentes |
|--------|--------|-------------|
| `plantation.commands` | Comandos entre componentes | Todos |
| `plantation.events` | Eventos do sistema | Todos |
| `plantation.mutex.requests` | Ricart-Agrawala requests | Tratores, Drone, Pivô |
| `plantation.mutex.replies` | Ricart-Agrawala replies | Tratores, Drone, Pivô |
| `plantation.election` | Bully election messages | Todos |
| `plantation.heartbeat` | Leader heartbeats | Líderes |
| `plantation.resources.silo_port` | Mutex para silo | Tratores |
| `plantation.resources.landing_pad` | Mutex para landing pad | Drones |
| `plantation.resources.water_tank` | Mutex para água | Pivôs |

### **🔧 Kafka Adapter**

O `KafkaMessageAdapter` mantém **compatibilidade total** com os algoritmos da Etapa 4:

```python
# O código dos algoritmos não muda!
self.mutex.request_cs()  # Funciona via Kafka automaticamente
```

---

## 🧪 **Demonstrações dos Algoritmos**

### **🕰️ 1. Relógios de Lamport**
- Cada mensagem carrega timestamp Lamport
- Ordenação causal mantida entre componentes
- Visível no dashboard em tempo real

### **📊 2. Relógios Vetoriais**
- Detecção de eventos concorrentes
- Causalidade exata entre componentes
- Comparação de vetores no sistema

### **🔒 3. Exclusão Mútua (Ricart-Agrawala)**
- **Tratores**: Competem pelo **silo port**
- **Drone**: Acesso exclusivo ao **landing pad**
- **Pivôs**: Acesso ao **reservatório de água**
- Sem coordenador central - totalmente distribuído

### **👑 4. Eleição de Líder (Bully)**
- **Tratores**: Líder coordena operações agrícolas
- **Pivôs**: Líder gerencia irrigação distribuída
- **Sensores**: Líder centraliza dados meteorológicos
- Eleições automáticas em caso de falha

---

## 📁 **Estrutura do Projeto - Etapa 5**

```
codigo/
├── 📁 kafka/                    # Integração Kafka
│   ├── kafka_adapter.py         # Adapter principal
│   ├── topics.py               # Definição de tópicos
│   └── __init__.py
│
├── 📁 services/                 # Serviços independentes
│   ├── tractor_service.py      # Serviço de trator
│   ├── drone_service.py        # Serviço de drone
│   ├── pivot_service.py        # Serviço de pivô
│   ├── sensor_service.py       # Serviço de sensor
│   └── __init__.py
│
├── 📁 dashboard/                # Dashboard web
│   ├── web_dashboard.py        # Servidor Flask
│   ├── templates/
│   │   └── dashboard.html      # Interface web
│   └── requirements.txt
│
├── 📁 deploy/                   # Deploy e containers
│   ├── docker-compose.yml      # Orquestração completa
│   ├── Dockerfile.service      # Container para serviços
│   ├── Dockerfile.dashboard    # Container para dashboard
│   ├── entrypoint-service.sh   # Script de entrada
│   └── scripts/
│       ├── start-demo.sh       # Iniciar demonstração
│       └── stop-demo.sh        # Parar demonstração
│
├── 📁 entities/                 # Componentes (Etapa 4 + novo)
│   ├── pivot_system.py         # NOVO: Sistema de pivô
│   ├── tractor.py              # Mantido da Etapa 4
│   ├── drone.py                # Mantido da Etapa 4
│   └── weather_station.py      # Mantido da Etapa 4
│
├── 📁 core/                     # Algoritmos (mantidos)
│   ├── lamport_clock.py
│   ├── vector_clock.py
│   ├── mutual_exclusion.py
│   └── leader_election.py
│
└── 📁 shared/                   # Protocolos (estendidos)
    └── message_protocol_v2.py
```

---

## 🌟 **Novidades da Etapa 5**

### **💧 Sistema de Pivô (Novo Componente)**

- **Irrigação automática** baseada em dados meteorológicos
- **Mutex para reservatório**: Acesso exclusivo à água
- **Eleição de líder**: Coordenação de múltiplos pivôs
- **Integração com sensores**: Decisões baseadas em dados reais

### **🌐 Dashboard Web Visual**

- **Interface moderna** com Bootstrap e Chart.js
- **WebSocket em tempo real** para updates automáticos
- **Visualização de algoritmos** (mutex, eleição, clocks)
- **Monitoramento completo** do sistema distribuído

### **🐳 Distribuição Real**

- **6 containers independentes** simulando computadores
- **Kafka cluster** para comunicação
- **Isolamento de rede** e recursos
- **Escalabilidade horizontal** facilmente configurável

---

## 🧪 **Cenários de Teste**

### **Teste 1: Startup Completo**
```bash
./deploy/scripts/start-demo.sh
# Observar: eleições iniciais, estabelecimento de líderes
```

### **Teste 2: Exclusão Mútua**
```bash
# Via dashboard, observar tratores competindo pelo silo
# Apenas um por vez acessa o recurso
```

### **Teste 3: Falha de Líder**
```bash
# Parar container do líder atual
docker-compose -f deploy/docker-compose.yml stop tractor-01
# Observar nova eleição automática
```

### **Teste 4: Comunicação Distribuída**
```bash
# Observar mensagens fluindo via Kafka Topics
# Dashboard mostra fluxo em tempo real
```

---

## 📈 **Métricas Implementadas**

- **📊 Throughput de mensagens**: Mensagens/segundo via Kafka
- **⏱️ Latência de comunicação**: Tempo entre envio e recebimento
- **🔄 Eficiência de algoritmos**: Sucessos de mutex/election
- **📡 Saúde dos componentes**: Uptime, heartbeats
- **💾 Uso de recursos**: CPU, memória dos containers

---

## 🔍 **Troubleshooting**

### **Problema: Kafka não inicia**
```bash
# Verificar portas
sudo netstat -tulpn | grep :9092

# Limpar volumes
docker-compose -f deploy/docker-compose.yml down --volumes

# Reiniciar completo
./deploy/scripts/start-demo.sh
```

### **Problema: Dashboard não conecta**
```bash
# Verificar logs do dashboard
docker-compose -f deploy/docker-compose.yml logs dashboard

# Verificar se Kafka está acessível
docker-compose -f deploy/docker-compose.yml exec dashboard ping kafka
```

### **Problema: Serviços não se comunicam**
```bash
# Verificar topics do Kafka
docker-compose -f deploy/docker-compose.yml exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Ver mensagens em tempo real
docker-compose -f deploy/docker-compose.yml exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic plantation.events --from-beginning
```

---

## 🎓 **Conceitos Demonstrados**

### **✅ Middleware**
- Apache Kafka como Message Broker
- Topics, Partitions, Consumer Groups
- Publish-Subscribe pattern

### **✅ Sistemas Distribuídos**
- Comunicação entre processos via rede
- Tolerância a falhas parciais
- Sincronização distribuída

### **✅ Algoritmos Fundamentais**
- Relógios lógicos (Lamport e Vetorial)
- Exclusão mútua distribuída
- Eleição de líder
- Consenso distribuído

### **✅ Engenharia de Software**
- Containerização com Docker
- Orquestração com Docker Compose
- Microserviços arquiteturalmente independentes
- Monitoramento e observabilidade

---

## 🚀 **Próximos Passos Possíveis**

- **🔄 Replicação**: Múltiplas instâncias de cada componente
- **🔐 Segurança**: Autenticação e autorização
- **📊 Persistência**: Banco de dados distribuído
- **🌍 Deploy real**: Kubernetes em múltiplas máquinas
- **⚡ Performance**: Otimizações de throughput

---

## 👤 **Autor**

**Sistema de Gestão de Plantação - Etapa 5**
Sistemas Distribuídos 2024/2025
Implementação com Apache Kafka

## 📄 **Licença**

Este projeto é parte de um trabalho acadêmico demonstrando conceitos fundamentais de sistemas distribuídos com middleware real.

---

**🌱 Happy Distributed Computing! 🌱**