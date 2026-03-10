# 💻 Pacote do Cliente (Computadores 2-6)

## O que este pacote contém:
- Terminais interativos (drone, tractor, weather)
- Algoritmos distribuídos (mutex, election, clocks)
- Script de configuração automática

## Como usar:
1. Execute: `./setup_client.sh TIPO ID`
   Exemplos:
   - `./setup_client.sh drone drone-01`
   - `./setup_client.sh tractor tractor-01`
   - `./setup_client.sh weather weather-01`

2. Informe o IP do servidor quando solicitado

3. Execute: `./start_terminal.sh`

## Tipos de terminal:
- **drone**: Patrulhamento aéreo, pouso, escaneamento
- **tractor**: Plantio, colheita, acesso ao silo
- **weather**: Dados meteorológicos, previsões, alertas

## Comandos principais por terminal:
### Drone:
- `patrol [zona]` - Patrulha se não estiver chovendo
- `scan [zona]` - Escaneamento se visibilidade boa
- `land` - Solicita pouso
- `emergency` - Procedimento de emergência

### Trator:
- `plant [zona]` - Planta se solo adequado
- `harvest [zona]` - Colhe se não estiver chovendo
- `silo` - Acesso exclusivo ao silo
- `fuel` - Verifica combustível

### Estação Meteorológica:
- `weather` - Dados completos
- `forecast [horas]` - Previsão do tempo
- `alert` - Emite alerta manual
- `set [param] [valor]` - Simula mudanças
- `broadcast` - Transmite dados imediatamente
