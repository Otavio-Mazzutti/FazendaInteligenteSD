# Sistema Distribuído - Etapa 5 Final

## Sistema de Gestão de Plantação com Kafka

Este projeto implementa um sistema distribuído completo para gestão de plantação usando Apache Kafka como middleware, demonstrando algoritmos fundamentais de sistemas distribuídos através de terminais interativos.

## 🎯 Funcionalidades Principais

### ✅ **Sistema Kafka Completo**
- Middleware Apache Kafka para comunicação distribuída
- Terminais interativos com comandos condicionais
- Dashboard web em tempo real
- Distribuição automática entre múltiplos computadores

### ✅ **Algoritmos Distribuídos Implementados**

#### 🕰️ 1. Relógios de Lamport
**Arquivo**: `core/lamport_clock.py`
- Ordenação causal de eventos
- Sincronização lógica entre componentes
- Implementação completa do algoritmo Lamport

#### 🔄 2. Relógios Vetoriais
**Arquivo**: `core/vector_clock.py`
- Detecção de concorrência
- Ordenação parcial de eventos
- Relações happens-before

#### 🔒 3. Exclusão Mútua (Ricart-Agrawala)
**Arquivo**: `core/mutual_exclusion.py`
- Acesso exclusivo a recursos compartilhados
- Algoritmo distribuído sem servidor central
- Coordenação entre tratores para acesso ao silo

#### 👑 4. Eleição de Líder (Bully)
**Arquivo**: `core/leader_election.py`
- Eleição automática de coordenador
- Tolerância a falhas
- Recuperação automática

## 📁 Estrutura do Projeto

```
├── 📁 core/                     # Algoritmos distribuídos fundamentais
│   ├── lamport_clock.py         # Relógios de Lamport
│   ├── vector_clock.py          # Relógios Vetoriais
│   ├── mutual_exclusion.py      # Exclusão Mútua (Ricart-Agrawala)
│   └── leader_election.py       # Eleição de Líder (Bully)
├── 📁 interactive/              # Terminais interativos
│   ├── drone_terminal.py        # Terminal do drone
│   ├── tractor_terminal.py      # Terminal do trator
│   └── weather_terminal.py      # Terminal meteorológico
├── 📁 kafkalib/                 # Integração Kafka
│   ├── kafka_adapter.py         # Adaptador Kafka
│   └── topics.py               # Definição de tópicos
├── 📁 shared/                   # Protocolos compartilhados
├── 📁 setup_scripts/            # Scripts de configuração
├── 📁 distribution_packages/    # Pacotes para distribuição
├── simple_dashboard.py          # Dashboard web principal
└── requirements.txt            # Dependências
```

## 🚀 Como Usar

### **Opção A: Teste Local (Uma Máquina)**
```bash
# 1. Ativar ambiente virtual
source test_env/bin/activate

# 2. Dashboard (Terminal 1)
python3 simple_dashboard.py

# 3. Estação Meteorológica (Terminal 2)
cd interactive && python3 weather_terminal.py --id weather-01

# 4. Drone (Terminal 3)
cd interactive && python3 drone_terminal.py --id drone-01

# 5. Trator (Terminal 4)
cd interactive && python3 tractor_terminal.py --id tractor-01
```

### **Opção B: Distribuição Real (Múltiplos Computadores)**
1. **Computador 1**: Baixar `servidor_kafka_dashboard.tar.gz` → `./setup_server.sh`
2. **Computadores 2-N**: Baixar `cliente_terminais.tar.gz` → `./setup_client.sh TIPO ID`
3. Seguir o `GUIA_DISTRIBUICAO_MULTI_COMPUTADOR.md`

## 🎮 Comandos dos Terminais

### **🌤️ Weather Terminal:**
- `weather` - Dados meteorológicos atuais
- `set rain true/false` - Simular chuva
- `set soil_moisture [0-100]` - Ajustar umidade do solo
- `alert` - Emitir alerta meteorológico
- `broadcast` - Transmitir dados imediatamente

### **🚁 Drone Terminal:**
- `patrol [zona]` - Patrulhar (só se não estiver chovendo)
- `scan [zona]` - Escanear área (só se visibilidade boa)
- `land` - Solicitar pouso
- `emergency` - Procedimento de emergência
- `weather` - Consultar condições meteorológicas

### **🚜 Tractor Terminal:**
- `plant [zona]` - Plantar (só se solo adequado)
- `harvest [zona]` - Colher (só se não estiver chovendo)
- `silo` - Acesso exclusivo ao silo (mutex)
- `fuel` - Verificar combustível
- `weather` - Consultar condições do solo

## 🌐 Dashboard em Tempo Real

**URL**: `http://localhost:5001` (ou IP do servidor)

**Funcionalidades**:
- Contadores de componentes ativos
- Stream de mensagens Kafka em tempo real
- Visualização de decisões condicionais
- Algoritmos distribuídos funcionando
- Estatísticas de comunicação

## 🎭 Cenários de Demonstração

### **1. 🌧️ Chuva Impede Operações**
- Weather station detecta chuva
- Drone cancela patrulhamento
- Trator cancela colheita
- Demonstra coordenação condicional

### **2. 🌱 Condições do Solo**
- Solo muito seco impede plantio
- Ajuste de umidade permite operação
- Mostra tomada de decisão baseada em dados

### **3. 🏭 Exclusão Mútua**
- Múltiplos tratores competem pelo silo
- Algoritmo Ricart-Agrawala coordena acesso
- Demonstra sincronização distribuída

### **4. ⚡ Tolerância a Falhas**
- Desconexão de componentes
- Sistema continua operando
- Reconexão automática

## 📚 Documentação Completa

- `GUIA_DISTRIBUICAO_MULTI_COMPUTADOR.md` - Guia de distribuição
- `ROTEIRO_DEMONSTRACAO_COMPLETO.md` - Roteiro para apresentações
- `RELATORIO_FINAL_SISTEMA_DISTRIBUIDO.html` - Relatório técnico completo

## 🛠️ Requisitos

- Python 3.7+
- Apache Kafka (via Docker)
- kafka-python==2.0.2
- flask==2.3.0
- flask-socketio==5.3.0

## 🎯 Conceitos Demonstrados

✅ **Middleware distribuído** (Apache Kafka)
✅ **Comandos condicionais** baseados no estado do sistema
✅ **Algoritmos distribuídos** (mutex, eleição, relógios lógicos)
✅ **Coordenação entre processos** autônomos
✅ **Visualização em tempo real**
✅ **Tolerância a falhas**
✅ **Distribuição multi-computador**

---

## 🏆 Sistema Completo Pronto!

**Sistema distribuído real funcionando em 4-6 computadores, demonstrando:**
- Middleware (Kafka) ✅
- Algoritmos distribuídos (mutex, eleição, relógios lógicos) ✅
- Tomada de decisão condicional ✅
- Comunicação assíncrona ✅
- Visualização em tempo real ✅
- Tolerância a falhas ✅

**🎉 Ideal para apresentações acadêmicas e demonstrações didáticas!**