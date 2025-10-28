#ifndef COMMON_H
#define COMMON_H

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <time.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/select.h>

/* Tipos de pacote */
enum {
    PKT_DESC = 1,      /* descoberta (cliente -> broadcast)              */
    PKT_DESC_ACK = 2,  /* descoberta ACK (servidor -> unicast)           */
    PKT_REQ = 3,       /* requisição de transferência (cliente -> server)*/
    PKT_REQ_ACK = 4    /* ACK de requisição (server -> cliente)          */
};

/* Pacote de tamanho fixo (wire format) - simples e portável */
#pragma pack(push,1)
typedef struct {
    uint16_t type;     /* PKT_* */
    uint32_t seqn;     /* para REQ: id da req; para ACK: último processado */
    uint32_t a;        /* REQ: dest_addr (IPv4 em rede) | ACK: new_balance */
    uint32_t b;        /* REQ: value | ACK: reservado (0) */
} packet_t;
#pragma pack(pop)

static inline void pkt_clear(packet_t* p) { memset(p, 0, sizeof(*p)); }

/* util: timestamp "YYYY-MM-DD HH:MM:SS" */
static inline void now_string(char* out, size_t n) {
    time_t t = time(NULL);
    struct tm tmv;
    localtime_r(&t, &tmv);
    strftime(out, n, "%Y-%m-%d %H:%M:%S", &tmv);
}

/* util: set socket non-blocking (0 ok / -1 err) */
static inline int set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) return -1;
    return 0;
}

/* util: parse IPv4 dotted string to uint32_t (network order). Returns 0 on error. */
static inline uint32_t parse_ipv4_net(const char* s) {
    struct in_addr addr;
    if (inet_pton(AF_INET, s, &addr) != 1) return 0;
    return addr.s_addr; /* already in network order */
}

/* util: format IPv4 (network order) to string */
static inline void ipv4_to_str(uint32_t net_addr, char* buf, size_t n) {
    struct in_addr a = { .s_addr = net_addr };
    const char* p = inet_ntop(AF_INET, &a, buf, n);
    if (!p) snprintf(buf, n, "0.0.0.0");
}

/* ======= Estruturas compartilhadas no servidor ======= */

typedef struct client_node {
    uint32_t addr;      /* IPv4 em ordem de rede */
    uint32_t last_req;  /* último ID processado */
    uint32_t balance;   /* saldo atual */
    struct client_node* next;
} client_t;

typedef struct msg_node {
    char* line;                 /* linha já formatada p/ interface */
    struct msg_node* next;
} msg_t;

typedef struct {
    /* tabela de clientes: hash simples por endereço */
    client_t* buckets[1024];

    /* histórico agregado */
    uint64_t num_transactions;
    uint64_t total_transferred;
    uint64_t total_balance;

    /* sincronização leitor/escritor da "tabela" */
    pthread_rwlock_t table_rwlock;

    /* fila de mensagens p/ thread de interface (leitor bloqueante) */
    pthread_mutex_t iface_mtx;
    pthread_cond_t  iface_cv;
    msg_t* iface_head;
    msg_t* iface_tail;

    /* parâmetros */
    uint16_t port;
    uint32_t initial_balance_net; /* em rede, para registro */
} server_state_t;

/* hash trivial */
static inline unsigned hash_addr(uint32_t addr) {
    /* Thomas Wang 32-bit mix (reduz colisões) */
    uint32_t x = ntohl(addr);
    x = (x ^ 61) ^ (x >> 16);
    x = x + (x << 3);
    x = x ^ (x >> 4);
    x = x * 0x27d4eb2d;
    x = x ^ (x >> 15);
    return x & 1023u;
}

/* fila interface */
static inline void iface_push(server_state_t* st, const char* s) {
    msg_t* m = (msg_t*)malloc(sizeof(*m));
    if (!m) return;
    size_t L = strlen(s);
    m->line = (char*)malloc(L+1);
    if (!m->line) { free(m); return; }
    memcpy(m->line, s, L+1);
    m->next = NULL;

    pthread_mutex_lock(&st->iface_mtx);
    if (st->iface_tail) st->iface_tail->next = m;
    else st->iface_head = m;
    st->iface_tail = m;
    pthread_cond_signal(&st->iface_cv);
    pthread_mutex_unlock(&st->iface_mtx);
}

static inline char* iface_pop_block(server_state_t* st) {
    pthread_mutex_lock(&st->iface_mtx);
    while (!st->iface_head) {
        pthread_cond_wait(&st->iface_cv, &st->iface_mtx);
    }
    msg_t* m = st->iface_head;
    st->iface_head = m->next;
    if (!st->iface_head) st->iface_tail = NULL;
    pthread_mutex_unlock(&st->iface_mtx);

    char* s = m->line;
    free(m);
    return s;
}

/* buscar/registrar cliente */
static inline client_t* client_lookup_locked(server_state_t* st, uint32_t addr) {
    unsigned h = hash_addr(addr);
    client_t* c = st->buckets[h];
    while (c) {
        if (c->addr == addr) return c;
        c = c->next;
    }
    return NULL;
}

static inline client_t* client_add_locked(server_state_t* st, uint32_t addr, uint32_t initial_balance_host) {
    unsigned h = hash_addr(addr);
    client_t* c = (client_t*)calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->addr = addr;
    c->last_req = 0;
    c->balance = initial_balance_host;
    c->next = st->buckets[h];
    st->buckets[h] = c;
    st->total_balance += initial_balance_host;
    return c;
}

/* util do servidor: formatação conforme especificação */
static inline void fmt_server_initial(char* buf, size_t n, server_state_t* st) {
    char ts[32]; now_string(ts, sizeof(ts));
    snprintf(buf, n, "%s num transactions %llu total transferred %llu total balance %llu\n",
        ts, (unsigned long long)st->num_transactions,
        (unsigned long long)st->total_transferred,
        (unsigned long long)st->total_balance);
}

#endif /* COMMON_H */
