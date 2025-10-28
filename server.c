#include "common.h"

static volatile int g_running = 1;

typedef struct {
    server_state_t* st;
    int sockfd;
} thread_args_t;

static void on_sigint(int s) {
    (void)s;
    g_running = 0;
}

static void* iface_thread(void* arg) {
    server_state_t* st = (server_state_t*)arg;
    for (;;) {
        char* line = iface_pop_block(st);

        /* leitor bloqueante: protege leitura da "tabela" enquanto imprime */
        pthread_rwlock_rdlock(&st->table_rwlock);
        /* Nota: a linha já é pré-formatada; o lock aqui serve para cumprir a
           regra: enquanto lê (interface), escritores aguardam. */
        fputs(line, stdout);
        fflush(stdout);
        pthread_rwlock_unlock(&st->table_rwlock);
        free(line);
    }
    return NULL;
}

/* worker para processar REQ */
typedef struct {
    server_state_t* st;
    int sockfd;
    struct sockaddr_in src;
    packet_t pkt; /* cópia do pacote recebido */
} req_worker_arg_t;

static void* req_worker(void* arg) {
    req_worker_arg_t* wa = (req_worker_arg_t*)arg;
    server_state_t* st = wa->st;
    packet_t in = wa->pkt;
    struct sockaddr_in src = wa->src;

    uint32_t src_addr_net = src.sin_addr.s_addr;
    uint32_t seqn = ntohl(in.seqn);
    uint32_t dest_net = in.a;
    uint32_t value = ntohl(in.b);

    char src_str[32], dest_str[32], ts[32];
    ipv4_to_str(src_addr_net, src_str, sizeof(src_str));
    ipv4_to_str(dest_net, dest_str, sizeof(dest_str));
    now_string(ts, sizeof(ts));

    uint64_t new_num_transactions;
    uint64_t new_total_transferred;
    uint64_t total_balance_snapshot;
    uint32_t new_balance_origin;
    int duplicate = 0;
    int out_of_order = 0;
    int insufficient = 0;
    int processed = 0;

    /* Escritor: atualiza tabela e histórico */
    pthread_rwlock_wrlock(&st->table_rwlock);

    client_t* origin = client_lookup_locked(st, src_addr_net);
    client_t* dest   = client_lookup_locked(st, dest_net);

    if (!origin) {
        /* Se por algum motivo não registrado (p.ex. não fez descoberta),
           registre com saldo inicial, para não travar o teste. */
        origin = client_add_locked(st, src_addr_net, ntohl(st->initial_balance_net));
    }
    if (!dest) {
        /* Se destino não existir, ignore transferência (mantém ordem). */
        dest = NULL;
    }

    if (seqn == origin->last_req + 1) {
        /* nova requisição na ordem */
        processed = 1;
        if (value == 0) {
            /* consulta de saldo: conta como processada, sem mudar saldos */
        } else if (dest && origin->balance >= value) {
            origin->balance -= value;
            dest->balance   += value;
            st->total_transferred += value;
        } else if (!dest || origin->balance < value) {
            /* saldo insuficiente ou destino inexistente: não transfere */
            insufficient = 1;
        }
        origin->last_req = seqn;
        st->num_transactions += 1;
    } else if (seqn <= origin->last_req) {
        /* duplicada */
        duplicate = 1;
        /* nada é alterado */
    } else {
        /* fora de ordem (um ID foi perdido) */
        out_of_order = 1;
        /* nada é alterado */
    }

    new_num_transactions   = st->num_transactions;
    new_total_transferred  = st->total_transferred;
    total_balance_snapshot = st->total_balance;
    new_balance_origin     = origin->balance;

    pthread_rwlock_unlock(&st->table_rwlock);

    /* Prepara e envia ACK */
    packet_t ack; pkt_clear(&ack);
    ack.type = htons(PKT_REQ_ACK);
    if (duplicate || out_of_order) {
        ack.seqn = htonl(origin->last_req); /* último processado */
    } else {
        ack.seqn = htonl(seqn);
    }
    ack.a = htonl(new_balance_origin); /* new_balance */

    sendto(wa->sockfd, &ack, sizeof(ack), 0, (struct sockaddr*)&src, sizeof(src));

    /* Preparar linha p/ interface conforme especificação */
    char line[512];
    if (duplicate) {
        /* linha única (com DUP!!) */
        snprintf(line, sizeof(line),
            "%s client %s DUP!! id req %u dest %s value %u num transactions %llu total transferred %llu total balance %llu\n",
            ts, src_str, seqn, dest_str, value,
            (unsigned long long)new_num_transactions,
            (unsigned long long)new_total_transferred,
            (unsigned long long)total_balance_snapshot
        );
    } else {
        /* 3 linhas como no enunciado */
        snprintf(line, sizeof(line),
            "%s client %s id req %u dest %s value %u\n"
            "num transactions %llu\n"
            "total transferred %llu total balance %llu\n",
            ts, src_str, seqn, dest_str, value,
            (unsigned long long)new_num_transactions,
            (unsigned long long)new_total_transferred,
            (unsigned long long)total_balance_snapshot
        );
    }
    iface_push(st, line);

    free(wa);
    return NULL;
}

int main(int argc, char** argv) {
    if (argc != 2) {
        fprintf(stderr, "Uso: %s <porta>\n", argv[0]);
        return 1;
    }
    uint16_t port = (uint16_t)atoi(argv[1]);

    signal(SIGINT, on_sigint);
    signal(SIGTERM, on_sigint);

    int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd < 0) { perror("socket"); return 1; }

    int yes = 1;
    setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    setsockopt(sockfd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(sockfd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }

    server_state_t st; memset(&st, 0, sizeof(st));
    st.port = port;
    st.initial_balance_net = htonl(100); /* N = 100 reais */
    pthread_rwlock_init(&st.table_rwlock, NULL);
    pthread_mutex_init(&st.iface_mtx, NULL);
    pthread_cond_init(&st.iface_cv, NULL);

    /* Thread de interface */
    pthread_t iface_tid;
    pthread_create(&iface_tid, NULL, iface_thread, &st);

    /* Mensagem inicial obrigatória */
    char init_line[256];
    fmt_server_initial(init_line, sizeof(init_line), &st);
    iface_push(&st, init_line);

    /* Loop de recebimento (descoberta + requisições) */
    while (g_running) {
        packet_t p; struct sockaddr_in src; socklen_t slen = sizeof(src);
        ssize_t r = recvfrom(sockfd, &p, sizeof(p), 0, (struct sockaddr*)&src, &slen);
        if (r < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) { usleep(1000); continue; }
            /* erro real */
            perror("recvfrom");
            break;
        }
        if ((size_t)r < sizeof(p)) {
            /* pacote curto — ignore */
            continue;
        }
        uint16_t type = ntohs(p.type);

        if (type == PKT_DESC) {
            /* registrar cliente e responder DESC_ACK */
            pthread_rwlock_wrlock(&st.table_rwlock);
            client_t* c = client_lookup_locked(&st, src.sin_addr.s_addr);
            if (!c) {
                c = client_add_locked(&st, src.sin_addr.s_addr, ntohl(st.initial_balance_net));
            }
            pthread_rwlock_unlock(&st.table_rwlock);

            packet_t ack; pkt_clear(&ack);
            ack.type = htons(PKT_DESC_ACK);
            ack.seqn = 0;
            sendto(sockfd, &ack, sizeof(ack), 0, (struct sockaddr*)&src, sizeof(src));
        } else if (type == PKT_REQ) {
            /* spawn worker para processar */
            req_worker_arg_t* wa = (req_worker_arg_t*)malloc(sizeof(*wa));
            if (!wa) continue;
            wa->st = &st;
            wa->sockfd = sockfd;
            wa->src = src;
            wa->pkt = p;
            pthread_t tid;
            pthread_create(&tid, NULL, req_worker, wa);
            pthread_detach(tid);
        } else {
            /* ignora outros tipos */
        }
    }

    /* Nunca chega aqui em execução normal, pois iface_thread é "infinita". */
    close(sockfd);
    return 0;
}
