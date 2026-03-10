# ✅ Checklist de Distribuição

## Antes da Demonstração:

### Preparação da Rede:
- [ ] Todos os computadores na mesma rede
- [ ] Firewalls configurados (portas 9092, 5001)
- [ ] IPs dos computadores anotados

### Computador 1 (Servidor):
- [ ] Docker instalado e rodando
- [ ] Python 3.7+ instalado
- [ ] Pacote `servidor_kafka_dashboard.tar.gz` baixado
- [ ] `./setup_server.sh` executado com sucesso
- [ ] IP do servidor anotado
- [ ] Dashboard acessível via navegador

### Computador 2 (Weather-01):
- [ ] Python 3.7+ instalado
- [ ] Pacote `cliente_terminais.tar.gz` baixado
- [ ] `./setup_client.sh weather weather-01` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: `./start_terminal.sh`

### Computador 3 (Drone-01):
- [ ] Python 3.7+ instalado
- [ ] Pacote `cliente_terminais.tar.gz` baixado
- [ ] `./setup_client.sh drone drone-01` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: `./start_terminal.sh`

### Computador 4 (Tractor-01):
- [ ] Python 3.7+ instalado
- [ ] Pacote `cliente_terminais.tar.gz` baixado
- [ ] `./setup_client.sh tractor tractor-01` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: `./start_terminal.sh`

### Computador 5 (Tractor-02):
- [ ] Python 3.7+ instalado
- [ ] Pacote `cliente_terminais.tar.gz` baixado
- [ ] `./setup_client.sh tractor tractor-02` executado
- [ ] Teste de conectividade OK
- [ ] Terminal funciona: `./start_terminal.sh`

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
- Testar: `telnet IP_SERVIDOR 9092`
- Verificar firewall

### "Import errors":
- Verificar estrutura de diretórios
- Reinstalar: `pip install kafka-python`

### Dashboard não carrega:
- Verificar: http://IP_SERVIDOR:5001 (não localhost!)
- Verificar firewall porta 5001

### Terminais não respondem:
- Verificar logs do Kafka: `docker logs kafka-server`
- Testar conectividade: `./test_connection.sh`
