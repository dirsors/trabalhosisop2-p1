#include "common.h"

static volatile int g_running = 1;

typedef struct {
    int sockfd;
    struct sockaddr_in srv;
    uint32_t next_seq;
    pthread_mutex_t mtx;
    pthread_cond_t  cv;
    /* fila simples de comandos (dest,value) */
    struct cmd_node {
        uint32_t dest_net;
        uint32_t value;
        struct cmd_node* next;
    } *head, *tail;
} client_state_t;

static void on_sigint(int s) {
    (void)s;
    g_running = 0;
}

/* adicionar comando na fila */
static void enqueue_cmd(client_state_t* st, uint32_t dest_net, uint32_t value) {
    struct cmd_node* n = (struct cmd_node*)malloc(sizeof(*n));
    if (!n) return;
    n->dest_net = dest_net;
    n->value = value;
    n->next = NULL;

    pthread_mutex_lock(&st->mtx);
    if (st->tail) st->tail->next = n;
    else st->head = n;
    st->tail = n;
    pthread_cond_signal(&st->cv);
    pthread_mutex_unlock(&st->mtx);
}

/* remover comando; bloqueia até existir */
static int dequeue_cmd_block(client_state_t* st, uint32_t* dest_net, uint32_t* value) {
    pthread_mutex_lock(&st->mtx);
    while (!st->head && g_running) {
        pthread_cond_wait(&st->cv, &st->mtx);
    }
    if (!g_running) { pthread_mutex_unlock(&st->mtx); return 0; }
    struct cmd_node* n = st->head;
    st->head = n->next;
    if (!st->head) st->tail = NULL;
    pthread_mutex_unlock(&st->mtx);

    *dest_net = n->dest_net;
    *value = n->value;
    free(n);
    return 1;
}

/* Thread de leitura de stdin */
static void* input_thread(void* arg) {
    client_state_t* st = (client_state_t*)arg;
    char line[256];
    while (g_running && fgets(line, sizeof(line), stdin)) {
        /* formato: IP VALOR */
        char ip[128]; unsigned v;
        if (sscanf(line, "%127s %u", ip, &v) == 2) {
            uint32_t dest_net = parse_ipv4_net(ip);
            if (!dest_net) {
                fprintf(stderr, "Endereço inválido: %s\n", ip);
                continue;
            }
            enqueue_cmd(st, dest_net, v);
        }
        /* silencioso conforme especificação */
    }
    g_running = 0; /* EOF */
    pthread_cond_broadcast(&st->cv);
    return NULL;
}

/* Thread de envio/recebimento (sequencial) */
static void* net_thread(void* arg) {
    client_state_t* st = (client_state_t*)arg;

    while (g_running) {
        uint32_t dest_net, value;
        if (!dequeue_cmd_block(st, &dest_net, &value)) break;

        uint32_t my_seq = __sync_fetch_and_add(&st->next_seq, 1);

        /* Monta REQ */
        packet_t req; pkt_clear(&req);
        req.type = htons(PKT_REQ);
        req.seqn = htonl(my_seq);
        req.a = dest_net;
        req.b = htonl(value);

        /* retransmissão com timeout (10 ms) até ACK correto */
        for (;;) {
            sendto(st->sockfd, &req, sizeof(req), 0, (struct sockaddr*)&st->srv, sizeof(st->srv));

            fd_set rfds;
            FD_ZERO(&rfds);
            FD_SET(st->sockfd, &rfds);
            struct timeval tv; tv.tv_sec = 0; tv.tv_usec = 10000; /* 10 ms */

            int sel = select(st->sockfd+1, &rfds, NULL, NULL, &tv);
            if (sel < 0) {
                if (errno == EINTR) continue;
                perror("select");
                break;
            } else if (sel == 0) {
                /* timeout -> retransmitir */
                continue;
            } else {
                packet_t ack; struct sockaddr_in from; socklen_t flen = sizeof(from);
                ssize_t r = recvfrom(st->sockfd, &ack, sizeof(ack), 0, (struct sockaddr*)&from, &flen);
                if (r < 0) { if (errno == EINTR) continue; perror("recvfrom"); break; }
                if ((size_t)r < sizeof(ack)) continue;
                if (ntohs(ack.type) != PKT_REQ_ACK) continue;

                uint32_t ack_seq = ntohl(ack.seqn);
                uint32_t new_balance = ntohl(ack.a);

                if (ack_seq == my_seq) {
                    /* ACK válido desta requisição */
                    char ts[32], srv_ip[32], dest_ip[32];
                    now_string(ts, sizeof(ts));
                    ipv4_to_str(st->srv.sin_addr.s_addr, srv_ip, sizeof(srv_ip));
                    ipv4_to_str(dest_net, dest_ip, sizeof(dest_ip));
                    printf("%s server %s id req %u dest %s value %u new balance %u\n",
                           ts, srv_ip, my_seq, dest_ip, value, new_balance);
                    fflush(stdout);
                    break; /* próxima requisição */
                } else {
                    /* ACK de req anterior (ou fora de ordem) -> continuar aguardando */
                    continue;
                }
            }
        }
    }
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
    setsockopt(sockfd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));
    setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    /* Descoberta: enviar para 255.255.255.255 */
    struct sockaddr_in bcast = {0};
    bcast.sin_family = AF_INET;
    bcast.sin_port = htons(port);
    bcast.sin_addr.s_addr = INADDR_BROADCAST;

    packet_t desc; pkt_clear(&desc);
    desc.type = htons(PKT_DESC);

    /* socket com receive timeout curto p/ descoberta */
    struct timeval tv; tv.tv_sec = 0; tv.tv_usec = 500000; /* 500 ms */
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    if (sendto(sockfd, &desc, sizeof(desc), 0, (struct sockaddr*)&bcast, sizeof(bcast)) < 0) {
        perror("sendto broadcast");
        return 1;
    }

    /* esperar DESC_ACK; na mesma porta */
    struct sockaddr_in srv = {0}; socklen_t slen = sizeof(srv);
    packet_t ack; ssize_t r = recvfrom(sockfd, &ack, sizeof(ack), 0, (struct sockaddr*)&srv, &slen);
    if (r < 0) {
        perror("descoberta recvfrom");
        return 1;
    }
    if (ntohs(ack.type) != PKT_DESC_ACK) {
        fprintf(stderr, "Resposta inesperada na descoberta\n");
        return 1;
    }

    /* Imprime: "YYYY-mm-dd HH:MM:SS server addr <ip>" */
    char ts[32], ip[32]; now_string(ts, sizeof(ts));
    inet_ntop(AF_INET, &srv.sin_addr, ip, sizeof(ip));
    printf("%s server addr %s\n", ts, ip);
    fflush(stdout);

    /* Depois, troca timeout de recepção para o net_thread (usaremos select) */
    tv.tv_sec = 0; tv.tv_usec = 0;
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    client_state_t st; memset(&st, 0, sizeof(st));
    st.sockfd = sockfd;
    st.srv = srv;
    st.next_seq = 1; /* começa em 1 */
    pthread_mutex_init(&st.mtx, NULL);
    pthread_cond_init(&st.cv, NULL);

    pthread_t tin, tnet;
    pthread_create(&tin, NULL, input_thread, &st);
    pthread_create(&tnet, NULL, net_thread, &st);

    pthread_join(tin, NULL);
    pthread_join(tnet, NULL);

    close(sockfd);
    return 0;
}
