#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <poll.h>
#include <cassert>
#include <sys/timerfd.h>
#include <vector>
#include <queue>

struct ReceiverState {
    uint16_t expected_seq;
    std::map<uint16_t, std::vector<char>> out_of_order;
    std::queue<char> ready;
    pthread_cond_t can_read;
};

using namespace std;

int listen_fd;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

int recv_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);
    
    /* We will write code here as to not have sync problems with recv_handler */
    struct ReceiverState *r = (struct ReceiverState *)cons[conn_id]->receiver_state;
    while(r->ready.empty()) {
        pthread_cond_wait(&r->can_read, &cons[conn_id]->con_lock);
    }

    while (size < len && !r->ready.empty()) {
        buffer[size] = r->ready.front();
        r->ready.pop();
        size++;
    }

    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    return size;
}

void *receiver_handler(void *arg)
{

    char segment[MAX_SEGMENT_SIZE];
    int res;
    DEBUG_PRINT("Starting recviver handler\n");

    while (1) {

        int conn_id = -1;
        do {
            res = recv_message_or_timeout(segment, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        if (conn_id == -1 || cons.find(conn_id) == cons.end()) {
            continue;
        }

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        /* Handle segment received from the sender. We use this between locks
        as to not have synchronization issues with the recv_data calls which are
        on the main thread */

        ReceiverState *r = (ReceiverState *)cons[conn_id]->receiver_state;
        struct poli_tcp_data_hdr *data = (struct poli_tcp_data_hdr*)segment;
        uint16_t seq = ntohs(data->seq_num);
        uint16_t len = ntohs(data->len);
        if (seq == r->expected_seq) {
            char *payload = segment + sizeof(struct poli_tcp_data_hdr);
            for (int i = 0; i < len; i++) {
                r->ready.push(payload[i]);
            }
            r->expected_seq++;

            pthread_cond_signal(&r->can_read);

            struct poli_tcp_ctrl_hdr control;
            control.ack_num = htons(r->expected_seq);
            control.conn_id = conn_id;
            control.protocol_id = POLI_PROTOCOL_ID;
            control.recv_window = 0;
            control.type = TYPE_ACK;
            send(cons[conn_id]->sockfd, &control, sizeof(control), 0);
        } else {
            char *payload = segment + sizeof(struct poli_tcp_data_hdr);
            r->out_of_order[seq] = std::vector<char>(payload, payload + len);

            struct poli_tcp_ctrl_hdr control;
            control.ack_num = htons(r->expected_seq);
            control.conn_id = conn_id;
            control.protocol_id = POLI_PROTOCOL_ID;
            control.recv_window = 0;
            control.type = TYPE_ACK;
            send(cons[conn_id]->sockfd, &control, sizeof(control), 0);
        }

        while (r->out_of_order.count(r->expected_seq) > 0) {
            std::vector<char> &seg = r->out_of_order[r->expected_seq];
            for (char c : seg) {
                r->ready.push(c);
            }
            r->out_of_order.erase(r->expected_seq);
            r->expected_seq++;
        }
        pthread_cond_signal(&r->can_read);

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }

    
}

int wait4connect(uint32_t ip, uint16_t port)
{
    /* TODO: Implement the Three Way Handshake on the receiver part. This blocks
     * until a connection is established. */

    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    con->receiver_state = new ReceiverState();
    ReceiverState *r = (ReceiverState *)con->receiver_state;
    r->expected_seq = 0;
    pthread_cond_init(&r->can_read, NULL);
    int conn_id = cons.size();
    con->sender_state = NULL;

    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    socklen_t slen = sizeof(addr);
    struct poli_tcp_ctrl_hdr control;
    DEBUG_PRINT("Waiting for SYN on port %d\n", BASE_PORT);
    do {
        int rc = recvfrom(listen_fd, &control, sizeof(control), 0, 
                        (struct sockaddr *)&addr, &slen);
    } while (control.protocol_id != POLI_PROTOCOL_ID || control.type != TYPE_SYN);
    DEBUG_PRINT("Received SYN from client\n");

    /* This can be used to set a timer on a socket, useful once we received a
     * SYN. You may want to disable by setting the time to 0 (tv_sec = 0,
     * tv_usec = 0)
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    } */

    /* Receive SYN on the connection socket. Create a new socket and bind it to
     * the chosen port. Send the data port number via SYN-ACK to the client */
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in new_addr;
    new_addr.sin_family = AF_INET;
    new_addr.sin_port = 0;
    new_addr.sin_addr.s_addr = INADDR_ANY;
    int rc = bind(con->sockfd, (struct sockaddr*)&new_addr, sizeof(new_addr));
    if(rc < 0) {
        DEBUG_PRINT("bind problems");
    }

    socklen_t n_slen = sizeof(new_addr);

    rc = getsockname(con->sockfd, (struct sockaddr *)&new_addr, &n_slen);
    if(rc < 0) {
        DEBUG_PRINT("getsockname problem");
    }
    uint16_t new_port = ntohs(new_addr.sin_port);
    DEBUG_PRINT("New socket bound on port %d\n", new_port);


    struct poli_tcp_ctrl_hdr synack;
    synack.protocol_id = POLI_PROTOCOL_ID;
    synack.conn_id = conn_id;
    synack.type = TYPE_SYN_ACK;
    synack.ack_num = 0;
    synack.recv_window = htons(new_port);

    rc = sendto(listen_fd, &synack, sizeof(synack), 0, 
                (struct sockaddr *)&addr, slen);

    struct poli_tcp_ctrl_hdr ack;
    do {
        int rc = recvfrom(con->sockfd, &ack, sizeof(ack), 0, 
                        (struct sockaddr *)&addr, &slen);
    } while (ack.protocol_id != POLI_PROTOCOL_ID || ack.type != TYPE_ACK);
    DEBUG_PRINT("Received ACK, connection established\n");

    rc = connect(con->sockfd, (struct sockaddr *)&addr, sizeof(addr));
    if (rc < 0) {
        DEBUG_PRINT("connect problems on receiver\n");
    }

    data_fds[fdmax].fd = listen_fd;
    data_fds[fdmax].events = POLLIN;
    timer_fds[fdmax].fd = -1;
    fdmax++;


    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on a connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 1;    
    spec.it_value.tv_nsec = 0; // 50000000
    spec.it_interval.tv_sec = 1;    
    spec.it_interval.tv_nsec = 0;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;    

    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});

    DEBUG_PRINT("Connection established!");

    return conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    pthread_t thread1;
    int ret;

    /* TODO: Create the connection socket and bind it to 8031 */
    listen_fd = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in addr;
    addr.sin_port = htons(BASE_PORT);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;

    int rc = bind(listen_fd, (struct sockaddr*)&addr, sizeof(addr));
    if (rc < 0) {
        DEBUG_PRINT("bind error");
    }

    ret = pthread_create( &thread1, NULL, receiver_handler, NULL);
    assert(ret == 0);
}
