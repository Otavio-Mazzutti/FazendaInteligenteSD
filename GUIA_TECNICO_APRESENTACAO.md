# 📋 Guia Técnico Completo - Sistema Distribuído de Plantação

## 🎯 Visão Geral Executiva

Este projeto implementa um **sistema distribuído real** para gestão de plantação utilizando **Apache Kafka** como middleware, demonstrando algoritmos fundamentais de sistemas distribuídos através de terminais interativos com comandos condicionais inteligentes.

### **Principais Características**:
- ✅ **4 Algoritmos Distribuídos Clássicos** implementados
- ✅ **Kafka como Middleware** para comunicação escalável
- ✅ **Terminais Interativos** com inteligência condicional
- ✅ **Dashboard em Tempo Real** para monitoramento
- ✅ **Distribuição Multi-Computador** pronta para produção

---

## 📁 Estrutura Arquitetural do Projeto

```
sistema-distribuido/
├── 📂 core/                    # Algoritmos distribuídos fundamentais
│   ├── lamport_clock.py        # Relógio Lógico de Lamport
│   ├── vector_clock.py         # Relógio Vetorial
│   ├── mutual_exclusion.py     # Exclusão Mútua (Ricart-Agrawala)
│   └── leader_election.py      # Eleição de Líder (Bully)
├── 📂 interactive/             # Terminais com comandos condicionais
│   ├── drone_terminal.py       # Terminal de drone
│   ├── tractor_terminal.py     # Terminal de trator
│   └── weather_terminal.py     # Terminal meteorológico
├── 📂 kafkalib/                # Integração Kafka
│   ├── kafka_adapter.py        # Adaptador e abstração
│   └── topics.py              # Definição de tópicos
├── 📂 shared/                  # Protocolos de mensagens
│   └── message_protocol_v2.py  # Estrutura de mensagens
├── 📂 setup_scripts/           # Scripts de configuração
│   ├── setup_server.sh         # Configuração do servidor
│   └── setup_client.sh         # Configuração dos clientes
├── 📂 distribution_packages/   # Pacotes para distribuição
└── simple_dashboard.py         # Dashboard web em tempo real
```

---

## 🧠 Análise Detalhada do Diretório `core/`

### 🕰️ 1. Relógio de Lamport (`lamport_clock.py`)

#### **Conceito Teórico:**
O relógio de Lamport estabelece ordenação causal de eventos em sistemas distribuídos sem sincronização física de clocks.

#### **Algoritmo Implementado:**
```python
# Regras do Algoritmo de Lamport:
1. Evento interno: L = L + 1
2. Envio de mensagem: L = L + 1, anexar L à mensagem
3. Recebimento: L = max(L_local, L_mensagem) + 1
```

#### **Implementação Técnica:**

**Classe Principal:**
```python
class LamportClock:
    def __init__(self, process_id: str):
        self.process_id = process_id
        self._time = 0
        self._lock = threading.Lock()  # Thread safety
        self._event_log = []           # Histórico completo

    def tick(self, event_type: str) -> int:
        """Evento interno - incrementa relógio"""
        with self._lock:
            self._time += 1
            self._log_event("INTERNAL", event_type)
            return self._time

    def send_event(self, action: str) -> int:
        """Envio de mensagem - incrementa e retorna timestamp"""
        with self._lock:
            self._time += 1
            self._log_event("SEND", action)
            return self._time

    def receive_event(self, received_timestamp: int, sender_id: str) -> int:
        """Recebimento - sincroniza com timestamp recebido"""
        with self._lock:
            self._time = max(self._time, received_timestamp) + 1
            self._log_event("RECEIVE", f"from {sender_id}")
            return self._time
```

#### **Thread Safety:**
- **Lock Protection**: Todas as operações usam `threading.Lock()` para acesso atômico
- **Event Logging**: Cada operação é registrada com timestamp físico para debugging
- **Statistics**: Contadores thread-safe para análise (`_total_ticks`, `_total_sends`, `_total_receives`)

#### **Recursos Avançados:**
```python
def get_statistics(self) -> Dict[str, int]:
    """Retorna estatísticas detalhadas do relógio"""
    return {
        'current_time': self._time,
        'total_events': len(self._event_log),
        'internal_ticks': self._total_ticks,
        'sends': self._total_sends,
        'receives': self._total_receives
    }
```

---

### 🔄 2. Relógio Vetorial (`vector_clock.py`)

#### **Conceito Teórico:**
Detecta causalidade exata e identifica eventos concorrentes. Mais preciso que Lamport para determinar relações happens-before.

#### **Algoritmo Implementado:**
```python
# Para processo Pi com vetor V:
1. Evento interno: V[i] = V[i] + 1
2. Envio: V[i] = V[i] + 1, enviar vetor V completo
3. Recebimento: Para todo j: V[j] = max(V[j], V_msg[j]), depois V[i] = V[i] + 1
```

#### **Implementação Técnica:**

**Classe Principal:**
```python
class VectorClock:
    def __init__(self, process_id: str, all_process_ids: List[str]):
        self.process_id = process_id
        self.process_list = sorted(all_process_ids)  # Ordem consistente
        self._vector = {pid: 0 for pid in self.process_list}
        self._lock = threading.Lock()

    def tick(self, event_type: str) -> Dict[str, int]:
        """Evento interno - incrementa apenas próprio relógio"""
        with self._lock:
            self._vector[self.process_id] += 1
            return deepcopy(self._vector)

    def receive_event(self, received_vector: Dict[str, int], sender_id: str) -> Dict[str, int]:
        """Sincroniza com vetor recebido e incrementa próprio"""
        with self._lock:
            for process_id in self._vector:
                if process_id in received_vector:
                    self._vector[process_id] = max(
                        self._vector[process_id],
                        received_vector[process_id]
                    )
            self._vector[self.process_id] += 1
            return deepcopy(self._vector)
```

#### **Detecção de Causalidade:**
```python
def compare(self, v1: Dict[str, int], v2: Dict[str, int]) -> str:
    """Determina relação causal entre dois vetores"""
    v1_before_v2 = all(v1[p] <= v2[p] for p in v1) and v1 != v2
    v2_before_v1 = all(v2[p] <= v1[p] for p in v1) and v1 != v2

    if v1_before_v2: return "happened-before"  # v1 → v2
    if v2_before_v1: return "happened-after"   # v2 → v1
    if v1 == v2: return "equal"                # Mesmo evento
    return "concurrent"                        # v1 || v2

def is_concurrent(self, v1: Dict[str, int], v2: Dict[str, int]) -> bool:
    """Verifica se dois eventos são concorrentes"""
    return self.compare(v1, v2) == "concurrent"
```

#### **Casos de Uso no Sistema:**
- **Debugging**: Identificar se operações conflitantes são realmente concorrentes
- **Conflict Resolution**: Resolver conflitos baseado em causalidade real
- **Consistency**: Garantir ordem causal na replicação de dados

---

### 🔒 3. Exclusão Mútua (`mutual_exclusion.py`)

#### **Algoritmo: Ricart-Agrawala Distribuído**
Algoritmo de exclusão mútua **sem coordenador central**, baseado em timestamps lógicos.

#### **Protocolo Detalhado:**

**Entrada na Seção Crítica:**
1. **REQUEST**: Enviar `REQUEST(timestamp, process_id)` para **TODOS** os outros processos
2. **Aguardar OK**: Esperar `OK` de **TODOS** os processos
3. **Entrar CS**: Quando recebidos todos os OKs, entrar na seção crítica

**Processamento de REQUEST:**
```python
def handle_request(self, sender_id: str, request_timestamp: int):
    """Processa REQUEST de outro processo"""
    with self._condition:
        if self._state == MutexState.RELEASED:
            # Não interessado - enviar OK imediatamente
            self._send_ok(sender_id)

        elif self._state == MutexState.HELD:
            # Em CS - adiar resposta
            self._deferred_requests.append(sender_id)

        elif self._state == MutexState.WANTED:
            # Conflito - comparar timestamps
            if (request_timestamp < self._request_timestamp or
                (request_timestamp == self._request_timestamp and sender_id < self.process_id)):
                # Outro processo tem prioridade
                self._send_ok(sender_id)
            else:
                # Nossa prioridade é maior - adiar
                self._deferred_requests.append(sender_id)
```

#### **Implementação de Estados:**
```python
class MutexState(Enum):
    RELEASED = "RELEASED"  # Não interessado na CS
    WANTED = "WANTED"      # Solicitando acesso à CS
    HELD = "HELD"          # Dentro da CS
```

**Classe Principal:**
```python
class RicartAgrawalaMutex:
    def request_cs(self, timeout: float = 30.0) -> bool:
        """BLOQUEANTE - solicita acesso à seção crítica"""
        with self._condition:
            if self._state != MutexState.RELEASED:
                return False

            # Mudar para estado WANTED
            self._state = MutexState.WANTED
            self._request_timestamp = self._lamport_clock.send_event("MUTEX_REQUEST")
            self._pending_oks = set(self._other_processes)

            # Enviar REQUEST para todos
            for process_id in self._other_processes:
                self._send_request(process_id, self._request_timestamp)

            # Aguardar todos os OKs com timeout
            while self._pending_oks and self._state == MutexState.WANTED:
                if not self._condition.wait(timeout):
                    return False  # Timeout

            # Entrar na CS
            if self._state == MutexState.WANTED:
                self._state = MutexState.HELD
                return True
            return False

    def release_cs(self):
        """Libera seção crítica e processa requests adiados"""
        with self._condition:
            if self._state != MutexState.HELD:
                return

            self._state = MutexState.RELEASED

            # Enviar OK para todos os requests adiados
            while self._deferred_requests:
                deferred_process = self._deferred_requests.popleft()
                self._send_ok(deferred_process)
```

#### **Thread Safety e Concorrência:**
- **Condition Variables**: `threading.Condition` para notificação eficiente entre threads
- **Deferred Queue**: `collections.deque` thread-safe para requests adiados
- **Timeout Protection**: Evita deadlock em caso de falhas de processo

#### **Propriedades Garantidas:**
- **Exclusão Mútua**: Máximo um processo na CS por vez
- **Progress**: Se um processo solicita CS, eventualmente conseguirá acesso
- **Fairness**: Ordem baseada em timestamps lógicos (FIFO causal)

---

### 👑 4. Eleição de Líder (`leader_election.py`)

#### **Algoritmo: Bully Election**
O processo com **maior ID sempre vence** a eleição.

#### **Protocolo Detalhado:**

**Detecção de Falha do Líder:**
```python
def _monitor_leader_heartbeat(self):
    """Thread que monitora heartbeats do líder"""
    while self._running:
        time.sleep(self.heartbeat_interval)

        with self._lock:
            if (self._state == ElectionState.FOLLOWER and
                self._current_leader and
                time.time() - self._last_heartbeat > self.heartbeat_timeout):

                # Líder falhou - iniciar eleição
                self.start_election("heartbeat_timeout")
```

**Processo de Eleição:**
```python
def start_election(self, reason: str):
    """Inicia processo de eleição"""
    with self._lock:
        if self._state == ElectionState.LEADER:
            return  # Já é líder

        self._state = ElectionState.CANDIDATE
        self._current_leader = None

        # Encontrar processos com ID maior
        higher_processes = [pid for pid in self._all_processes
                          if pid > self.process_id]

        if not higher_processes:
            # Nenhum processo maior - tornar-se líder
            self._become_leader()
        else:
            # Enviar ELECTION para processos maiores
            for process_id in higher_processes:
                self._send_election_message(process_id)

            # Aguardar COORDINATOR com timeout
            self._election_timeout = threading.Timer(
                self.election_timeout,
                self._handle_election_timeout
            )
            self._election_timeout.start()
```

**Tratamento de Mensagens:**
```python
def handle_election(self, sender_id: str):
    """Processa mensagem ELECTION"""
    with self._lock:
        if sender_id < self.process_id:
            # Processo menor está iniciando eleição
            self._send_election_ok(sender_id)

            # Iniciar própria eleição se não estiver em uma
            if self._state == ElectionState.FOLLOWER:
                self.start_election("received_election_from_lower")

def handle_coordinator(self, new_leader: str):
    """Processa anúncio de novo líder"""
    with self._lock:
        if new_leader > self.process_id:
            self._state = ElectionState.FOLLOWER
            self._current_leader = new_leader
            self._last_heartbeat = time.time()
```

#### **Estados de Eleição:**
```python
class ElectionState(Enum):
    FOLLOWER = "FOLLOWER"    # Seguindo um líder
    CANDIDATE = "CANDIDATE"  # Participando de eleição
    LEADER = "LEADER"        # É o líder atual
```

#### **Threads do Sistema:**
- **Monitor Thread**: Detecta falha do líder por timeout de heartbeat
- **Heartbeat Thread**: Envia sinais de vida quando é líder
- **Election Timeout**: Aguarda COORDINATOR ou assume liderança

#### **Características Importantes:**
- **Determinístico**: Sempre o processo com maior ID vence
- **Eventual Consistency**: Sistema sempre converge para um único líder
- **Failure Recovery**: Detecta falhas e reorganiza automaticamente

---

## 💻 Análise Detalhada do Diretório `interactive/`

### 🚁 1. Terminal do Drone (`drone_terminal.py`)

#### **Arquitetura Multi-Thread:**

**Thread Principal:**
```python
def _terminal_loop(self):
    """Loop principal de interface com usuário"""
    while self.running:
        try:
            command = input(f"{self.drone_id}> ").strip()
            if command:
                self._handle_command(command)
        except KeyboardInterrupt:
            self.stop()
```

**Consumer Thread:**
```python
def _consume_updates(self):
    """Thread que escuta eventos do Kafka em background"""
    while self.running:
        for message in self.consumer:
            self._process_kafka_message(message)
```

#### **Comandos Condicionais Inteligentes:**

**Patrulhamento com Verificação Meteorológica:**
```python
def _handle_patrol_command(self, command):
    """Patrulha APENAS se condições meteorológicas permitirem"""
    parts = command.split()
    zone = parts[1] if len(parts) > 1 else "default-zone"

    # Verificar condições meteorológicas
    weather_ok = True
    reasons = []

    for station_id, data in self.last_weather_data.items():
        # Não pode voar com chuva
        if data.get('rain', False):
            weather_ok = False
            reasons.append("chuva detectada")

        # Vento forte é perigoso
        wind_speed = data.get('wind_speed', 0)
        if wind_speed > 25:
            weather_ok = False
            reasons.append(f"vento forte ({wind_speed:.1f} km/h)")

        # Alta umidade reduz visibilidade
        humidity = data.get('humidity', 50)
        if humidity > 85:
            reasons.append(f"alta umidade ({humidity:.1f}%) - visibilidade reduzida")

    if not weather_ok:
        print(f"❌ OPERAÇÃO CANCELADA: {', '.join(reasons)}")
        return

    # Condições OK - executar patrulhamento
    self._execute_patrol(zone)
```

**Escaneamento com Análise de Visibilidade:**
```python
def _handle_scan_command(self, command):
    """Escaneamento só com boa visibilidade"""
    parts = command.split()
    zone = parts[1] if len(parts) > 1 else "default-zone"

    # Avaliar condições de visibilidade
    visibility_score = 100

    for station_id, data in self.last_weather_data.items():
        if data.get('rain', False):
            visibility_score -= 50
            print("⚠️ Chuva reduz visibilidade")

        humidity = data.get('humidity', 50)
        if humidity > 80:
            visibility_score -= 20
            print("⚠️ Alta umidade pode causar névoa")

        wind = data.get('wind_speed', 0)
        if wind > 20:
            visibility_score -= 15
            print("⚠️ Vento forte dificulta estabilização")

    if visibility_score < 60:
        print(f"❌ VISIBILIDADE INSUFICIENTE (Score: {visibility_score}/100)")
        return

    print(f"✅ Condições adequadas para escaneamento (Score: {visibility_score}/100)")
    self._execute_scan(zone)
```

#### **Integração Kafka:**

**Configuração do Consumer:**
```python
self.consumer = KafkaConsumer(
    'plantation.events',
    'plantation.weather',
    'plantation.commands',
    bootstrap_servers=['localhost:9092'],
    group_id=f'drone-terminal-{self.drone_id}',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)
```

**Producer para Comandos:**
```python
def _send_command(self, action: str, payload: Dict):
    """Envia comando via Kafka"""
    message = {
        'message_type': 'COMMAND',
        'sender_id': self.drone_id,
        'action': action,
        'payload': payload,
        'timestamp': datetime.now().isoformat(),
        'lamport_timestamp': self.lamport_clock.send_event(action)
    }

    self.producer.send('plantation.commands', value=message)
    print(f"📨 Comando enviado: {action}")
```

---

### 🚜 2. Terminal do Trator (`tractor_terminal.py`)

#### **Comandos Agrícolas Condicionais:**

**Plantio Inteligente:**
```python
def _handle_plant_command(self, command):
    """Plantio com análise completa das condições do solo"""
    parts = command.split()
    zone = parts[1] if len(parts) > 1 else "default-zone"

    # Análise detalhada das condições
    suitable_for_planting = True
    issues = []
    recommendations = []

    for location, data in self.weather_data.items():
        soil_moisture = data.get('soil_moisture', 50)
        temperature = data.get('temperature', 25)
        rain = data.get('rain', False)

        # Solo muito úmido
        if rain or soil_moisture > 80:
            suitable_for_planting = False
            issues.append("Solo muito úmido")
            recommendations.append("Aguardar drenagem natural")

        # Solo muito seco
        elif soil_moisture < 15:
            suitable_for_planting = False
            issues.append("Solo muito seco")
            recommendations.append("Irrigação necessária antes do plantio")

        # Temperatura inadequada
        elif temperature < 10 or temperature > 35:
            suitable_for_planting = False
            issues.append(f"Temperatura inadequada ({temperature:.1f}°C)")
            recommendations.append("Aguardar condições de temperatura ideais")

    if not suitable_for_planting:
        print(f"❌ PLANTIO NÃO RECOMENDADO:")
        for issue in issues:
            print(f"   • {issue}")
        print(f"💡 RECOMENDAÇÕES:")
        for rec in recommendations:
            print(f"   • {rec}")
        return

    # Condições adequadas - executar plantio
    print(f"✅ Condições ideais para plantio em {zone}")
    self._execute_planting(zone)
```

**Colheita com Proteção Meteorológica:**
```python
def _handle_harvest_command(self, command):
    """Colheita apenas em condições secas"""
    parts = command.split()
    zone = parts[1] if len(parts) > 1 else "default-zone"

    # Verificar se pode colher
    can_harvest = True
    weather_issues = []

    for location, data in self.weather_data.items():
        if data.get('rain', False):
            can_harvest = False
            weather_issues.append("Chuva ativa")

        humidity = data.get('humidity', 50)
        if humidity > 85:
            weather_issues.append("Alta umidade - risco de mofo")

        wind = data.get('wind_speed', 0)
        if wind > 30:
            can_harvest = False
            weather_issues.append(f"Vento muito forte ({wind:.1f} km/h)")

    if not can_harvest:
        print(f"❌ OPERAÇÃO CANCELADA: {', '.join(weather_issues)}")
        return

    if weather_issues:
        print(f"⚠️ ATENÇÃO: {', '.join(weather_issues)}")
        confirm = input("Continuar mesmo assim? (s/N): ").lower()
        if confirm != 's':
            print("Operação cancelada pelo operador")
            return

    print(f"✅ Iniciando colheita em {zone}")
    self._execute_harvest(zone)
```

#### **Acesso Exclusivo ao Silo (Mutex):**
```python
def _handle_silo_request(self):
    """Solicita acesso exclusivo ao silo usando algoritmo distribuído"""

    # Verificar status atual do silo
    if not self.silo_status.get("available", True):
        last_user = self.silo_status.get("last_used_by", "unknown")
        print(f"❌ ACESSO NEGADO: Silo ocupado por {last_user}")
        return

    print("🔄 Solicitando acesso exclusivo ao silo...")

    # Usar algoritmo Ricart-Agrawala via Kafka
    request_msg = {
        'message_type': 'COMMAND',
        'sender_id': self.tractor_id,
        'action': 'REQUEST_SILO',
        'payload': {
            'resource': 'silo-port',
            'request_timestamp': self.lamport_clock.send_event("MUTEX_REQUEST")
        },
        'timestamp': datetime.now().isoformat()
    }

    self.producer.send('plantation.mutex.requests', value=request_msg)

    # Aguardar resposta (implementado via consumer thread)
    print("⏳ Aguardando confirmação de outros tratores...")
```

---

### 🌤️ 3. Terminal Meteorológico (`weather_terminal.py`)

#### **Simulação Avançada de Dados:**

**Geração de Dados Realistas:**
```python
def _update_weather_simulation(self):
    """Atualiza simulação com variações realistas"""

    # Temperatura com variação gradual e ciclo dia/noite
    hour = datetime.now().hour
    if 6 <= hour <= 12:      # Manhã - esquentando
        temp_trend = random.uniform(0, 2)
    elif 12 <= hour <= 18:   # Tarde - estável alto
        temp_trend = random.uniform(-0.5, 0.5)
    elif 18 <= hour <= 22:   # Noite - esfriando
        temp_trend = random.uniform(-2, 0)
    else:                    # Madrugada - frio
        temp_trend = random.uniform(-1, 1)

    self.current_weather['temperature'] += temp_trend
    self.current_weather['temperature'] = max(0, min(45,
        self.current_weather['temperature']))

    # Umidade relacionada com temperatura
    if self.current_weather['temperature'] > 30:
        self.current_weather['humidity'] += random.uniform(-5, 2)
    else:
        self.current_weather['humidity'] += random.uniform(-2, 5)

    # Solo afetado pela chuva
    if self.current_weather['rain']:
        self.current_weather['soil_moisture'] += random.randint(2, 8)
    else:
        # Evaporação gradual
        evaporation = random.uniform(0.1, 0.5)
        if self.current_weather['temperature'] > 25:
            evaporation *= 1.5  # Mais evaporação com calor
        self.current_weather['soil_moisture'] -= evaporation

    # Manter dentro de limites realistas
    self.current_weather['humidity'] = max(20, min(100,
        self.current_weather['humidity']))
    self.current_weather['soil_moisture'] = max(0, min(100,
        self.current_weather['soil_moisture']))
```

**Previsão Meteorológica:**
```python
def _generate_forecast(self, command):
    """Gera previsão baseada em tendências atuais"""
    parts = command.split()
    hours = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 12

    print(f"\n🔮 PREVISÃO PARA PRÓXIMAS {hours} HORAS:")
    print("=" * 50)

    # Estado inicial
    forecast_temp = self.current_weather['temperature']
    forecast_humidity = self.current_weather['humidity']
    forecast_rain = self.current_weather['rain']

    for i in range(0, min(hours, 48), 6):  # Previsão a cada 6 horas
        future_time = datetime.now() + timedelta(hours=i)
        hour = future_time.hour

        # Variações baseadas na hora do dia
        if 6 <= hour <= 12:    # Manhã
            temp_variation = random.uniform(2, 5)
        elif 12 <= hour <= 18: # Tarde
            temp_variation = random.uniform(-1, 1)
        elif 18 <= hour <= 22: # Noite
            temp_variation = random.uniform(-3, -1)
        else:                  # Madrugada
            temp_variation = random.uniform(-2, 2)

        forecast_temp += temp_variation
        forecast_temp = max(5, min(40, forecast_temp))

        # Chance de chuva baseada em umidade
        rain_chance = min(80, forecast_humidity - 60) if forecast_humidity > 60 else 0

        print(f"⏰ {future_time.strftime('%d/%m %H:%M')} | "
              f"🌡️ {forecast_temp:.1f}°C | "
              f"💧 {forecast_humidity:.0f}% | "
              f"☔ {rain_chance:.0f}% chance")
```

#### **Sistema de Alertas Automáticos:**
```python
def _check_weather_alerts(self):
    """Verifica condições que requerem alertas"""
    alerts = []
    temp = self.current_weather['temperature']
    humidity = self.current_weather['humidity']
    soil = self.current_weather['soil_moisture']
    wind = self.current_weather['wind_speed']

    # Alertas de temperatura
    if temp > self.alert_thresholds['temperature_high']:
        alerts.append(f"🔥 Temperatura alta: {temp:.1f}°C")
    elif temp < self.alert_thresholds['temperature_low']:
        alerts.append(f"🧊 Temperatura baixa: {temp:.1f}°C")

    # Alertas de solo
    if soil < self.alert_thresholds['soil_dry']:
        alerts.append(f"🏜️ Solo seco: {soil:.1f}%")
    elif soil > self.alert_thresholds['soil_wet']:
        alerts.append(f"💧 Solo encharcado: {soil:.1f}%")

    # Alertas de vento
    if wind > self.alert_thresholds['wind_high']:
        alerts.append(f"🌪️ Vento forte: {wind:.1f} km/h")

    # Enviar alertas se necessário
    if alerts:
        self._broadcast_alerts(alerts)
```

#### **Auto-transmissão Periódica:**
```python
def _auto_broadcast_data(self):
    """Thread que transmite dados automaticamente a cada 30 segundos"""
    while self.running:
        try:
            # Atualizar simulação
            self._update_weather_simulation()

            # Verificar alertas
            self._check_weather_alerts()

            # Transmitir dados atualizados
            self._broadcast_current_data()

            # Aguardar próxima transmissão
            time.sleep(30)

        except Exception as e:
            print(f"❌ Erro na transmissão automática: {e}")
            time.sleep(5)
```

---

## ⚡ Análise Detalhada do Diretório `kafkalib/`

### 📡 1. Adaptador Kafka (`kafka_adapter.py`)

#### **Arquitetura do Adaptador:**

**Classe Principal - MessageRouterAdapter:**
```python
class MessageRouterAdapter:
    """Adaptador que abstrai complexidade do Kafka"""

    def __init__(self, component_id: str, consumer_groups: List[str]):
        self.component_id = component_id
        self.consumer_groups = consumer_groups
        self.producers = {}
        self.consumers = {}
        self.message_handlers = {}
        self._running = False

    def start(self):
        """Inicia conexões Kafka"""
        try:
            self._setup_producers()
            self._setup_consumers()
            self._start_consumer_threads()
            self._running = True
        except Exception as e:
            print(f"⚠️ Kafka não disponível - usando simulação local")
            self._setup_local_fallback()
```

#### **Configuração de Producers:**
```python
def _setup_producers(self):
    """Configura producers Kafka otimizados"""
    producer_config = {
        'bootstrap_servers': self.kafka_servers,
        'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
        'key_serializer': lambda k: k.encode('utf-8'),

        # Configurações de Performance
        'acks': 1,                    # Ack do líder da partição
        'retries': 3,                 # Tentativas em caso de erro
        'batch_size': 16384,          # Batch para eficiência
        'linger_ms': 10,              # Aguarda até 10ms para formar batch
        'buffer_memory': 33554432,    # Buffer de 32MB
    }

    self.producer = KafkaProducer(**producer_config)
```

#### **Consumers por Grupo:**
```python
def _setup_consumers(self):
    """Configura um consumer para cada grupo"""
    for group_id in self.consumer_groups:
        consumer_config = {
            'bootstrap_servers': self.kafka_servers,
            'group_id': f"{group_id}-{self.component_id}",
            'auto_offset_reset': 'latest',  # Apenas novas mensagens
            'value_deserializer': lambda m: json.loads(m.decode('utf-8')),

            # Configurações de Performance
            'fetch_min_bytes': 1,
            'fetch_max_wait_ms': 500,
            'max_poll_records': 100,
        }

        consumer = KafkaConsumer(**consumer_config)

        # Subscrever tópicos relevantes
        topics = self._get_topics_for_group(group_id)
        consumer.subscribe(topics)

        # Thread dedicada para este consumer
        thread = threading.Thread(
            target=self._consume_messages,
            args=(consumer, group_id)
        )
        thread.daemon = True
        thread.start()
```

#### **Roteamento Inteligente de Mensagens:**
```python
def _determine_topic(self, message) -> str:
    """Determina tópico baseado no tipo de mensagem"""
    action = message.get('action', '')
    payload = message.get('payload', {})

    # Algoritmos distribuídos
    if action.startswith('MUTEX_'):
        return (KafkaTopics.MUTEX_REQUESTS.value if 'REQUEST' in action
                else KafkaTopics.MUTEX_REPLIES.value)
    elif action.startswith('ELECTION_'):
        return KafkaTopics.ELECTION.value
    elif action == 'LEADER_HEARTBEAT':
        return KafkaTopics.HEARTBEAT.value

    # Recursos específicos
    elif 'resource' in payload:
        resource = payload['resource']
        resource_topic_map = {
            'landing_pad': KafkaTopics.LANDING_PAD.value,
            'silo-port': KafkaTopics.SILO_PORT.value,
            'water_tank': KafkaTopics.WATER_TANK.value
        }
        return resource_topic_map.get(resource, KafkaTopics.COMMANDS.value)

    # Tópicos gerais
    elif message.get('message_type') == 'EVENT':
        return KafkaTopics.EVENTS.value
    elif action.startswith('DADOS_'):
        return KafkaTopics.WEATHER_DATA.value
    else:
        return KafkaTopics.COMMANDS.value

def _determine_partition_key(self, message) -> str:
    """Chave de particionamento para ordenação"""
    action = message.get('action', '')
    payload = message.get('payload', {})
    sender = message.get('sender_id', '')

    # Mutex deve ser ordenado por recurso
    if 'MUTEX' in action and 'resource' in payload:
        return f"mutex.{payload['resource']}"

    # Election deve manter ordem global
    elif 'ELECTION' in action:
        return "global.election"

    # Comandos por remetente para ordem FIFO
    else:
        return f"component.{sender}"
```

#### **Fallback Local para Desenvolvimento:**
```python
def _setup_local_fallback(self):
    """Sistema funciona sem Kafka para desenvolvimento"""
    self.local_mode = True
    self.local_queues = defaultdict(queue.Queue)

    print("🔄 Modo local ativado - usando queues em memória")

    # Thread que simula entrega de mensagens
    def local_message_processor():
        while self._running:
            for queue_name, msg_queue in self.local_queues.items():
                try:
                    while not msg_queue.empty():
                        message = msg_queue.get_nowait()
                        self._process_message(message, queue_name)
                except queue.Empty:
                    pass
            time.sleep(0.1)

    thread = threading.Thread(target=local_message_processor)
    thread.daemon = True
    thread.start()
```

---

### 📋 2. Definição de Tópicos (`topics.py`)

#### **Hierarquia de Tópicos:**

**Comunicação Geral:**
```python
class KafkaTopics(Enum):
    # Comunicação básica
    COMMANDS = "plantation.commands"        # Comandos entre componentes
    EVENTS = "plantation.events"          # Eventos do sistema
    STATUS = "plantation.status"          # Status dos componentes

    # Dados específicos
    WEATHER_DATA = "plantation.weather"   # Dados meteorológicos
    SENSOR_DATA = "plantation.sensors"    # Dados de sensores

    # Algoritmos distribuídos
    MUTEX_REQUESTS = "plantation.mutex.requests"   # Ricart-Agrawala requests
    MUTEX_REPLIES = "plantation.mutex.replies"     # Ricart-Agrawala replies
    ELECTION = "plantation.election"               # Bully election messages
    HEARTBEAT = "plantation.heartbeat"             # Leader heartbeats

    # Recursos compartilhados
    LANDING_PAD = "plantation.resources.landing_pad"
    SILO_PORT = "plantation.resources.silo_port"
    WATER_TANK = "plantation.resources.water_tank"

    # Logs e monitoramento
    LOGS = "plantation.logs"              # Logs estruturados
    METRICS = "plantation.metrics"        # Métricas de performance
    DEBUG = "plantation.debug"            # Informações de debug
```

#### **Configurações por Tópico:**
```python
TOPIC_CONFIGS = {
    # Heartbeats - retenção curta, partição única para ordem
    KafkaTopics.HEARTBEAT: {
        'num_partitions': 1,
        'replication_factor': 1,
        'config': {
            'retention.ms': 3600000,      # 1 hora
            'segment.ms': 600000,         # 10 minutos
            'cleanup.policy': 'delete'
        }
    },

    # Election - ordem crítica, retenção média
    KafkaTopics.ELECTION: {
        'num_partitions': 1,              # Ordem global necessária
        'replication_factor': 1,
        'config': {
            'retention.ms': 86400000,     # 24 horas
            'min.insync.replicas': 1
        }
    },

    # Mutex - particionado por recurso
    KafkaTopics.MUTEX_REQUESTS: {
        'num_partitions': 5,              # Um recurso por partição
        'replication_factor': 1,
        'config': {
            'retention.ms': 3600000       # 1 hora
        }
    },

    # Events - alta throughput, múltiplas partições
    KafkaTopics.EVENTS: {
        'num_partitions': 10,
        'replication_factor': 1,
        'config': {
            'retention.ms': 604800000     # 7 dias
        }
    },

    # Logs - longa retenção para auditoria
    KafkaTopics.LOGS: {
        'num_partitions': 5,
        'replication_factor': 1,
        'config': {
            'retention.ms': 2592000000,   # 30 dias
            'compression.type': 'gzip'     # Compressão para economia
        }
    }
}
```

#### **Grupos de Consumidores:**
```python
class ConsumerGroups:
    """Grupos lógicos de consumidores"""

    # Por tipo de componente
    TRACTORS = "plantation.tractors"
    DRONES = "plantation.drones"
    WEATHER_STATIONS = "plantation.weather_stations"

    # Funcionalidades específicas
    MUTEX_PARTICIPANTS = "plantation.mutex.participants"
    ELECTION_PARTICIPANTS = "plantation.election.participants"

    # Monitoramento
    DASHBOARD = "plantation.dashboard"
    MONITORING = "plantation.monitoring"

    # Debug
    DEBUG_ALL = "plantation.debug.all"      # Recebe tudo para debug
```

#### **Chaves de Particionamento:**
```python
class MessageKeys:
    """Geração de chaves para particionamento correto"""

    @staticmethod
    def for_component(component_id: str) -> str:
        """Chave por componente - mantém ordem FIFO"""
        return f"component.{component_id}"

    @staticmethod
    def for_mutex(resource_name: str, process_id: str) -> str:
        """Chave por recurso - garante ordem na exclusão mútua"""
        return f"mutex.{resource_name}"

    @staticmethod
    def for_election() -> str:
        """Chave global - ordem total na eleição"""
        return "election.global"

    @staticmethod
    def for_resource(resource_type: str, resource_id: str) -> str:
        """Chave por recurso específico"""
        return f"resource.{resource_type}.{resource_id}"

    @staticmethod
    def for_zone(zone_name: str) -> str:
        """Chave por zona geográfica"""
        return f"zone.{zone_name}"
```

#### **Utilitários de Configuração:**
```python
def create_topics_if_not_exist(admin_client):
    """Cria tópicos automaticamente com configurações otimizadas"""
    existing_topics = admin_client.list_topics().topics

    topics_to_create = []
    for topic_enum in KafkaTopics:
        topic_name = topic_enum.value

        if topic_name not in existing_topics:
            config = TOPIC_CONFIGS.get(topic_enum, {})

            topic_spec = NewTopic(
                name=topic_name,
                num_partitions=config.get('num_partitions', 3),
                replication_factor=config.get('replication_factor', 1),
                topic_configs=config.get('config', {})
            )
            topics_to_create.append(topic_spec)

    if topics_to_create:
        admin_client.create_topics(topics_to_create)
        print(f"✅ Criados {len(topics_to_create)} tópicos")
```

---

## 📨 Análise do Diretório `shared/`

### 📋 1. Protocolo de Mensagens V2 (`message_protocol_v2.py`)

#### **Estrutura Base das Mensagens:**

**Classe Message (Compatibilidade Total):**
```python
@dataclass
class Message:
    # Campos originais da Etapa 3 (mantidos para compatibilidade)
    message_type: str               # COMMAND, EVENT, QUERY, REPLY
    sender_id: str                  # ID único do remetente
    action: str                     # Nome da ação/evento
    payload: Dict[str, Any]         # Dados específicos da mensagem
    recipient_id: Optional[str]     # Destinatário específico (None = broadcast)
    timestamp: str                  # Timestamp físico (ISO 8601)
    message_id: str                 # UUID único da mensagem
    priority: int                   # Prioridade (0=alta, 10=baixa)

    # Campos adicionados na Etapa 4 (relógios lógicos)
    lamport_timestamp: int = 0             # Timestamp de Lamport
    vector_timestamp: Dict[str, int] = field(default_factory=dict)

    # Campos da Etapa 5 (Kafka)
    kafka_topic: Optional[str] = None      # Tópico Kafka específico
    kafka_key: Optional[str] = None        # Chave de particionamento
    correlation_id: Optional[str] = None   # Para request-reply

    def __post_init__(self):
        """Inicialização automática de campos"""
        if not self.message_id:
            self.message_id = str(uuid.uuid4())
        if not self.timestamp:
            self.timestamp = datetime.now().isoformat()
        if not self.vector_timestamp:
            self.vector_timestamp = {}
```

#### **Tipos Especializados de Mensagens:**

**CommandMessage - Para Comandos:**
```python
class CommandMessage(Message):
    """Mensagem para solicitar ações"""

    def __init__(self, sender_id: str, action: str, payload: Dict[str, Any],
                 recipient_id: Optional[str] = None, **kwargs):
        super().__init__(
            message_type="COMMAND",
            sender_id=sender_id,
            action=action,
            payload=payload,
            recipient_id=recipient_id,
            **kwargs
        )

    def requires_ack(self) -> bool:
        """Verifica se comando precisa de confirmação"""
        critical_commands = ['MUTEX_REQUEST', 'ELECTION', 'EMERGENCY_STOP']
        return self.action in critical_commands
```

**EventMessage - Para Eventos:**
```python
class EventMessage(Message):
    """Mensagem para notificar eventos"""

    def __init__(self, sender_id: str, action: str, payload: Dict[str, Any], **kwargs):
        super().__init__(
            message_type="EVENT",
            sender_id=sender_id,
            action=action,
            payload=payload,
            recipient_id=None,  # Eventos são sempre broadcast
            **kwargs
        )

    def is_critical(self) -> bool:
        """Verifica se é evento crítico"""
        critical_events = ['COORDINATOR', 'SYSTEM_FAILURE', 'SAFETY_ALERT']
        return self.action in critical_events
```

**QueryMessage - Para Consultas:**
```python
class QueryMessage(Message):
    """Mensagem para solicitar informações"""

    def __init__(self, sender_id: str, action: str, payload: Dict[str, Any],
                 recipient_id: Optional[str] = None, **kwargs):
        super().__init__(
            message_type="QUERY",
            sender_id=sender_id,
            action=action,
            payload=payload,
            recipient_id=recipient_id,
            **kwargs
        )

        # Queries sempre precisam de correlation_id para resposta
        if not self.correlation_id:
            self.correlation_id = str(uuid.uuid4())
```

#### **Factory Pattern para Criação:**
```python
class MessageFactory:
    """Factory para criar mensagens padronizadas"""

    @staticmethod
    def create_command(sender_id: str, action: str, payload: Dict[str, Any] = None,
                      recipient_id: Optional[str] = None,
                      lamport_timestamp: int = 0,
                      vector_timestamp: Dict[str, int] = None) -> CommandMessage:

        return CommandMessage(
            sender_id=sender_id,
            action=action,
            payload=payload or {},
            recipient_id=recipient_id,
            lamport_timestamp=lamport_timestamp,
            vector_timestamp=vector_timestamp or {}
        )

    @staticmethod
    def create_mutex_request(sender_id: str, resource: str,
                           timestamp: int) -> CommandMessage:
        """Cria requisição de mutex padronizada"""
        return MessageFactory.create_command(
            sender_id=sender_id,
            action="MUTEX_REQUEST",
            payload={
                'resource': resource,
                'request_timestamp': timestamp
            },
            lamport_timestamp=timestamp
        )

    @staticmethod
    def create_election_message(sender_id: str, election_type: str,
                              target_id: Optional[str] = None) -> CommandMessage:
        """Cria mensagem de eleição"""
        return MessageFactory.create_command(
            sender_id=sender_id,
            action=f"ELECTION_{election_type}",
            payload={'election_type': election_type},
            recipient_id=target_id
        )
```

#### **Ações e Eventos Definidos:**

**Exclusão Mútua:**
```python
class Actions:
    # Ricart-Agrawala
    MUTEX_REQUEST = "MUTEX_REQUEST"
    MUTEX_OK = "MUTEX_OK"
    MUTEX_RELEASE = "MUTEX_RELEASE"

    # Recursos específicos
    REQUEST_LANDING = "REQUEST_LANDING"
    REQUEST_SILO = "REQUEST_SILO"
    REQUEST_WATER_TANK = "REQUEST_WATER_TANK"
```

**Eleição de Líder:**
```python
    # Bully Election
    ELECTION = "ELECTION"
    ELECTION_OK = "ELECTION_OK"

class Events:
    COORDINATOR = "COORDINATOR"
    LEADER_HEARTBEAT = "LEADER_HEARTBEAT"
    LEADER_FAILED = "LEADER_FAILED"
```

**Operações dos Terminais:**
```python
    # Drone
    PATROL_REQUEST = "PATROL_REQUEST"
    SCAN_REQUEST = "SCAN_REQUEST"
    LAND_REQUEST = "LAND_REQUEST"

    # Tractor
    PLANT_REQUEST = "PLANT_REQUEST"
    HARVEST_REQUEST = "HARVEST_REQUEST"

    # Weather
    WEATHER_UPDATE = "WEATHER_UPDATE"
    WEATHER_ALERT = "WEATHER_ALERT"
```

#### **Serialização e Deserialização:**
```python
def to_dict(self) -> Dict[str, Any]:
    """Converte para dicionário (Kafka JSON)"""
    return asdict(self)

def to_json(self) -> str:
    """Converte para JSON string"""
    return json.dumps(self.to_dict(), ensure_ascii=False, indent=2)

@classmethod
def from_dict(cls, data: Dict[str, Any]) -> 'Message':
    """Cria instância a partir de dicionário"""
    # Remove campos que não existem na classe
    valid_fields = {f.name for f in fields(cls)}
    filtered_data = {k: v for k, v in data.items() if k in valid_fields}

    return cls(**filtered_data)

@classmethod
def from_json(cls, json_str: str) -> 'Message':
    """Cria instância a partir de JSON"""
    return cls.from_dict(json.loads(json_str))
```

#### **Validação e Sanitização:**
```python
def validate(self) -> List[str]:
    """Valida campos obrigatórios"""
    errors = []

    if not self.sender_id:
        errors.append("sender_id é obrigatório")
    if not self.action:
        errors.append("action é obrigatório")
    if not self.message_type:
        errors.append("message_type é obrigatório")

    # Validar timestamp de Lamport
    if self.lamport_timestamp < 0:
        errors.append("lamport_timestamp deve ser >= 0")

    return errors

def sanitize(self):
    """Sanitiza dados de entrada"""
    # Remove caracteres perigosos
    if isinstance(self.payload, dict):
        self.payload = self._sanitize_dict(self.payload)

    # Limita tamanho do payload
    payload_str = json.dumps(self.payload)
    if len(payload_str) > 10000:  # 10KB limit
        raise ValueError("Payload muito grande")

def _sanitize_dict(self, data: Dict) -> Dict:
    """Remove conteúdo potencialmente perigoso"""
    sanitized = {}
    for key, value in data.items():
        if isinstance(value, str):
            # Remove caracteres de controle
            value = ''.join(c for c in value if ord(c) >= 32)
        elif isinstance(value, dict):
            value = self._sanitize_dict(value)
        sanitized[key] = value
    return sanitized
```

---

## ⚙️ Análise dos `setup_scripts/`

### 🖥️ 1. Script do Servidor (`setup_server.sh`)

```bash
#!/bin/bash
# Setup automático do servidor Kafka + Dashboard

echo "🖥️ CONFIGURANDO SERVIDOR KAFKA + DASHBOARD"
echo "=========================================="

# Detectar sistema operacional
if [[ "$OSTYPE" == "linux-gnu"* ]]; then
    OS="Linux"
elif [[ "$OSTYPE" == "darwin"* ]]; then
    OS="macOS"
elif [[ "$OSTYPE" == "msys" ]]; then
    OS="Windows"
fi

echo "🔍 Sistema detectado: $OS"

# Verificar Docker
if ! command -v docker &> /dev/null; then
    echo "❌ Docker não encontrado. Instalando..."
    if [[ $OS == "Linux" ]]; then
        curl -fsSL https://get.docker.com -o get-docker.sh
        sh get-docker.sh
    elif [[ $OS == "macOS" ]]; then
        echo "Instale Docker Desktop manualmente"
        exit 1
    fi
fi

# Verificar Python
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 não encontrado"
    exit 1
fi

# Configurar ambiente virtual
echo "🐍 Configurando ambiente Python..."
python3 -m venv kafka_env
source kafka_env/bin/activate
pip install -r requirements.txt

# Configurar Kafka via Docker
echo "🚀 Iniciando Kafka..."
cat > docker-compose.yml << 'EOF'
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
EOF

docker-compose up -d

# Aguardar Kafka ficar pronto
echo "⏳ Aguardando Kafka inicializar..."
sleep 30

# Criar tópicos
echo "📋 Criando tópicos Kafka..."
docker exec kafka-kafka-1 kafka-topics --create --topic plantation.commands --bootstrap-server localhost:9092
docker exec kafka-kafka-1 kafka-topics --create --topic plantation.events --bootstrap-server localhost:9092
# ... mais tópicos

# Detectar IP local
if command -v ip &> /dev/null; then
    LOCAL_IP=$(ip route get 8.8.8.8 | awk '{print $7; exit}')
else
    LOCAL_IP=$(ifconfig | grep -Eo 'inet (addr:)?([0-9]*\.){3}[0-9]*' | grep -v 127.0.0.1 | head -1 | cut -d' ' -f2)
fi

echo "🌐 IP do servidor: $LOCAL_IP"

# Configurar firewall
echo "🔒 Configurando firewall..."
if [[ $OS == "Linux" ]]; then
    sudo ufw allow 9092 2>/dev/null || echo "UFW não disponível"
    sudo ufw allow 5001 2>/dev/null || echo "UFW não disponível"
fi

# Iniciar dashboard
echo "📊 Iniciando dashboard..."
python3 simple_dashboard.py &

echo "✅ SERVIDOR CONFIGURADO COM SUCESSO!"
echo "📊 Dashboard: http://$LOCAL_IP:5001"
echo "🔗 Kafka: $LOCAL_IP:9092"
echo ""
echo "📋 Informe este IP para os clientes: $LOCAL_IP"
```

### 💻 2. Script do Cliente (`setup_client.sh`)

```bash
#!/bin/bash
# Setup automático dos terminais clientes

usage() {
    echo "Uso: $0 <tipo_terminal> <id_terminal>"
    echo "Tipos: drone, tractor, weather"
    echo "Exemplo: $0 drone drone-01"
    exit 1
}

# Validar argumentos
if [ $# -ne 2 ]; then
    usage
fi

TERMINAL_TYPE=$1
TERMINAL_ID=$2

echo "💻 CONFIGURANDO CLIENTE: $TERMINAL_TYPE ($TERMINAL_ID)"
echo "================================================="

# Validar tipo de terminal
case $TERMINAL_TYPE in
    drone|tractor|weather)
        ;;
    *)
        echo "❌ Tipo inválido: $TERMINAL_TYPE"
        usage
        ;;
esac

# Verificar Python
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 não encontrado"
    exit 1
fi

# Configurar ambiente
echo "🐍 Configurando ambiente Python..."
python3 -m venv client_env
source client_env/bin/activate
pip install kafka-python

# Solicitar IP do servidor
while true; do
    read -p "📡 IP do servidor Kafka: " SERVER_IP
    if [[ $SERVER_IP =~ ^[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}$ ]]; then
        break
    else
        echo "❌ IP inválido. Formato: 192.168.1.100"
    fi
done

# Testar conectividade
echo "🔄 Testando conexão com $SERVER_IP:9092..."
if timeout 5 bash -c "</dev/tcp/$SERVER_IP/9092"; then
    echo "✅ Conexão OK"
else
    echo "❌ Não foi possível conectar"
    exit 1
fi

# Criar script de inicialização
cat > start_terminal.sh << EOF
#!/bin/bash
echo "🚀 Iniciando $TERMINAL_TYPE ($TERMINAL_ID)"
source client_env/bin/activate
cd interactive
python3 ${TERMINAL_TYPE}_terminal.py --id $TERMINAL_ID --kafka-server $SERVER_IP:9092
EOF

chmod +x start_terminal.sh

# Criar script de teste
cat > test_connection.sh << EOF
#!/bin/bash
source client_env/bin/activate
python3 -c "
from kafka import KafkaProducer
import json
try:
    producer = KafkaProducer(
        bootstrap_servers=['$SERVER_IP:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    print('✅ Conexão Kafka OK')
except Exception as e:
    print(f'❌ Erro: {e}')
"
EOF

chmod +x test_connection.sh

echo "✅ CLIENTE CONFIGURADO COM SUCESSO!"
echo "🚀 Para iniciar: ./start_terminal.sh"
echo "🔧 Para testar: ./test_connection.sh"
```

---

## 🏗️ Arquitetura Geral do Sistema

### 🎯 Visão de Alto Nível

```
                    🌐 REDE LOCAL
                         |
    ┌─────────────────────┼─────────────────────┐
    │                    │                     │
┌───▼──┐            ┌────▼────┐            ┌───▼──┐
│COMP 1│            │ COMP 2  │            │COMP 3│
│      │            │         │            │      │
│☁️Kafka│◄──────────►│🌤️Weather│◄──────────►│🚁Drone│
│📊Dash │            │Terminal │            │Terminal│
└──────┘            └─────────┘            └──────┘
    │                    │                     │
    │               ┌────▼────┐            ┌───▼──┐
    │               │ COMP 4  │            │COMP 5│
    │               │         │            │      │
    └──────────────►│🚜Tractor│◄──────────►│🚜Tractor│
                    │Terminal │            │Terminal│
                    └─────────┘            └──────┘
```

### 🧵 Modelo de Processos e Threads

#### **Por Terminal (Processo Separado):**

**Thread Principal:**
- Interface de usuário (stdin/stdout)
- Processamento de comandos
- Coordenação geral

**Consumer Thread:**
- Escuta contínua de mensagens Kafka
- Processamento assíncrono de eventos
- Atualização de estado local

**Producer Thread (Opcional):**
- Envio assíncrono de mensagens
- Buffer de saída para performance

**Auto-Update Thread (Weather):**
- Transmissão automática a cada 30s
- Simulação de dados em tempo real
- Detecção e envio de alertas

**Exemplo - Arquitetura do Drone:**
```python
class DroneTerminal:
    def __init__(self, drone_id: str):
        self.drone_id = drone_id
        self.running = True

        # Estados locais
        self.current_zone = None
        self.battery_level = 100
        self.last_weather_data = {}

        # Algoritmos distribuídos
        self.lamport_clock = LamportClock(drone_id)
        self.vector_clock = VectorClock(drone_id, all_drones)
        self.mutex = RicartAgrawalaMutex(drone_id, landing_pad_users)
        self.election = BullyElection(drone_id, all_drones)

        # Threads
        self.consumer_thread = None
        self.heartbeat_thread = None

    def start(self):
        """Inicia todas as threads"""
        # Thread de consumer Kafka
        self.consumer_thread = threading.Thread(
            target=self._consume_updates
        )
        self.consumer_thread.daemon = True
        self.consumer_thread.start()

        # Thread de heartbeat (se for líder)
        self.heartbeat_thread = threading.Thread(
            target=self._send_heartbeats
        )
        self.heartbeat_thread.daemon = True
        self.heartbeat_thread.start()

        # Loop principal da interface
        self._terminal_loop()
```

### 🔄 Fluxos de Comunicação

#### **1. Comando Condicional Completo:**

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Usuário   │    │   Drone     │    │   Weather   │    │  Dashboard  │
│             │    │  Terminal   │    │  Terminal   │    │             │
└─────┬───────┘    └─────┬───────┘    └─────┬───────┘    └─────┬───────┘
      │                  │                  │                  │
      │ "patrol Zone-A"  │                  │                  │
      ├─────────────────►│                  │                  │
      │                  │                  │                  │
      │                  │ 1. Check local   │                  │
      │                  │    weather data  │                  │
      │                  │                  │                  │
      │                  │ 2. QUERY_WEATHER │                  │
      │                  ├─────────────────►│                  │
      │                  │                  │                  │
      │                  │ 3. WEATHER_DATA  │                  │
      │                  │◄─────────────────┤                  │
      │                  │                  │                  │
      │                  │ 4. Evaluate      │                  │
      │                  │    conditions    │                  │
      │                  │                  │                  │
      │                  │ 5. PATROL_STARTED│                  │
      │                  ├─────────────────────────────────────►│
      │                  │                  │                  │
      │ "Patrulha OK"    │                  │                  │
      │◄─────────────────┤                  │                  │
      │                  │                  │                  │
```

#### **2. Exclusão Mútua (Ricart-Agrawala):**

```
Tractor-01 quer acessar silo:

┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│ Tractor-01  │    │ Tractor-02  │    │ Tractor-03  │
└─────┬───────┘    └─────┬───────┘    └─────┬───────┘
      │                  │                  │
      │ 1. MUTEX_REQUEST │                  │
      │     (ts=50)      │                  │
      ├─────────────────►│                  │
      ├─────────────────────────────────────►│
      │                  │                  │
      │                  │ 2. Check state   │
      │                  │    (RELEASED)    │
      │                  │                  │
      │                  │ 3. MUTEX_OK      │
      │                  │                  │
      │◄─────────────────┤                  │
      │◄─────────────────────────────────────┤
      │                  │                  │
      │ 4. Got all OKs   │                  │
      │    Enter CS      │                  │
      │                  │                  │
      │ 5. Use silo...   │                  │
      │                  │                  │
      │ 6. MUTEX_RELEASE │                  │
      ├─────────────────►│                  │
      ├─────────────────────────────────────►│
      │                  │                  │
```

#### **3. Eleição de Líder (Bully):**

```
Drone-02 detecta falha do líder Drone-03:

┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Drone-01   │    │  Drone-02   │    │  Drone-03   │
│   (ID=1)    │    │   (ID=2)    │    │   (FALHOU)  │
└─────┬───────┘    └─────┬───────┘    └─────┬───────┘
      │                  │                  │
      │                  │ 1. Timeout       │
      │                  │    heartbeat     │
      │                  │                  │
      │                  │ 2. ELECTION      │
      │                  ├─────────────────►│ (no response)
      │                  │                  │
      │                  │ 3. Timeout       │
      │                  │    no response   │
      │                  │                  │
      │                  │ 4. COORDINATOR   │
      │◄─────────────────┤    (I'm leader)  │
      │                  │                  │
      │ 5. Accept new    │ 6. Start sending │
      │    leader        │    heartbeats    │
      │                  │                  │
```

### 🔧 Padrões Arquiteturais

#### **1. Publisher-Subscriber:**
- **Weather Station** publica dados meteorológicos
- **Todos os terminais** subscrevem eventos relevantes
- **Dashboard** subscreve tudo para monitoramento

#### **2. Request-Reply:**
- Comandos com acknowledgment obrigatório
- Queries síncronas com correlation_id
- Timeouts para evitar deadlock

#### **3. Message Queue:**
- Comandos enfileirados por prioridade
- FIFO por componente via partition key
- Ordenação global para algoritmos distribuídos

#### **4. Event Sourcing:**
- Histórico completo de eventos no Kafka
- Replay possível para debugging
- Auditoria completa do sistema

#### **5. Saga Pattern (Implícito):**
- Operações condicionais como transações distribuídas
- Compensação em caso de falha
- Coordenação via eventos

### 🛡️ Tolerância a Falhas

#### **Detecção de Falhas:**
```python
# Heartbeat monitoring
def _monitor_leader_heartbeat(self):
    while self._running:
        if time.time() - self._last_heartbeat > HEARTBEAT_TIMEOUT:
            self.start_election("leader_timeout")
        time.sleep(HEARTBEAT_INTERVAL)

# Mutex timeout
def request_cs(self, timeout=30.0):
    # ... enviar requests ...
    if not self._condition.wait(timeout):
        return False  # Timeout - assume falha
```

#### **Recuperação:**
- **Eleição automática** de novo líder
- **Consumer groups** garantem entrega de mensagens
- **Kafka offset management** evita perda de mensagens
- **Fallback local** quando Kafka indisponível

#### **Consistência:**
- **Timestamps de Lamport** para ordenação total
- **Vector clocks** para causalidade
- **Partition keys** para ordenação por recurso
- **At-least-once delivery** via Kafka

---

## 📊 Dashboard em Tempo Real (`simple_dashboard.py`)

### 🌐 Arquitetura Web

**Framework:** Flask + SocketIO para WebSockets em tempo real

**Componentes:**
```python
app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*")

# Threads
consumer_thread = None  # Consome mensagens Kafka
stats_thread = None     # Coleta estatísticas
```

### 📈 Funcionalidades

#### **1. Contadores em Tempo Real:**
```javascript
// Atualização via WebSocket
socket.on('stats_update', function(data) {
    document.getElementById('drone-count').textContent = data.drones;
    document.getElementById('tractor-count').textContent = data.tractors;
    document.getElementById('weather-count').textContent = data.weather_stations;
});
```

#### **2. Stream de Mensagens:**
- Todas as mensagens Kafka em tempo real
- Filtros por tipo e componente
- Destaque para algoritmos distribuídos

#### **3. Métricas de Performance:**
- Latência de mensagens
- Throughput por tópico
- Estatísticas dos algoritmos

---

## 🎯 Conclusão Técnica

### ✅ Algoritmos Implementados:
1. **Lamport Clock**: Ordenação causal ✓
2. **Vector Clock**: Detecção de concorrência ✓
3. **Ricart-Agrawala**: Exclusão mútua distribuída ✓
4. **Bully Election**: Eleição de líder ✓

### ✅ Características do Sistema:
- **Thread-Safe**: Todos os algoritmos protegidos
- **Fault-Tolerant**: Detecção e recuperação de falhas
- **Scalable**: Kafka permite adicionar componentes
- **Observable**: Dashboard e logs completos
- **Testable**: Modo local para desenvolvimento

### ✅ Aplicação Prática:
- **Comandos Condicionais**: Inteligência real nos terminais
- **Multi-Computer**: Pronto para distribuição real
- **Real-Time**: Dashboard atualizado instantaneamente
- **Production-Ready**: Scripts de setup automatizados

Este sistema demonstra implementação completa e robusta de conceitos fundamentais de sistemas distribuídos em um contexto aplicado realístico, servindo como excelente base para apresentações acadêmicas e estudos práticos.