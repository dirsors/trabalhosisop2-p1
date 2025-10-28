# INF01151 — SO II — Trabalho Prático (Etapa 1)

Implementação em **C** de um serviço distribuído simples (estilo PIX) com **UDP**, **threads** e **descoberta via broadcast**.

## Estrutura
```
.
├── Makefile
├── README.md
├── common.h
├── server.c
└── client.c
```

## Compilação
Requer GCC e pthreads (Linux).

```bash
make
```

Isso gera `servidor` e `cliente` na raiz.

## Execução (laboratório / mesma LAN)
1) **Servidor** (porta 4000 como exemplo):
```bash
./servidor 4000
```

2) **Cliente** (em outra máquina/terminal na mesma rede):
```bash
./cliente 4000
```
O cliente faz **descoberta via broadcast** e imprime o IP do servidor detectado.

## Uso do cliente
Digite linhas no formato:
```
IP_DESTINO VALOR
```
Exemplos:
```
10.1.1.3 10
10.1.1.2 0     # consulta saldo (sem transferência)
```
- O **ID da requisição** começa em 1 e é incrementado automaticamente (**uma por vez**).
- O cliente **aguarda ACK** (com timeout e **retransmissão**).
- Para encerrar, envie **EOF** (CTRL+D) ou **CTRL+C**.

## Regras implementadas
- **Descoberta**: o servidor atende `DESC` (broadcast) e responde `DESC_ACK` (unicast) registrando o cliente com **saldo inicial N = 100**.
- **Processamento**: cada `REQ` recebida gera **uma thread** que:
  - confere **ordem** (seq esperado = `last_req + 1`),
  - confere **saldo** (debitando/creditando quando há saldo),
  - atualiza **histórico agregado** (`num_transactions`, `total_transferred`, `total_balance`),
  - envia **ACK** (com `seqn` e `new_balance` do pagante),
  - registra mensagem para a **thread de interface** imprimir, no **formato exigido**.
- **Interface**: uma thread **leitora** bloqueia por novas atualizações e imprime mensagens;
  enquanto imprime, **escritores** (threads de processamento) são bloqueados via **rwlock**.
- **Duplicadas**: o servidor **não reprocesa** e imprime linha com `DUP!!` (formato conforme especificação).
- **Fora de ordem**: o servidor responde com ACK contendo o **último ID processado** do cliente.
- **Saldo insuficiente**: a requisição **é considerada processada** (para a ordem e para `num_transactions`),
  mas **não altera saldos** nem `total_transferred` — o cliente recebe ACK com o saldo **inalterado**.

> Observação: o formato do **ACK** segue a sugestão do enunciado (campos `seqn` e `new_balance`);
> em duplicadas/fora de ordem, o `seqn` do ACK reflete **o último ID já processado**.

## Observações de rede
- O cliente usa **broadcast** `255.255.255.255` na porta indicada. Algumas redes exigem permissão de broadcast.
- Se necessário, ajuste firewall: `sudo ufw allow 4000/udp` (ou desabilite temporariamente em ambiente de teste).
- Teste local/loopback: pode funcionar com broadcast no loopback dependendo do SO; preferencialmente use duas VMs/hosts na mesma LAN.

## Limpando
```bash
make clean
```
