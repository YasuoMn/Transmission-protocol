#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <cassert>
#include <poll.h>
#include <sys/timerfd.h>
#include <vector>
#include <cstring>
#include <algorithm>
struct SenderState {
    uint16_t send_base;
    uint16_t next_seq;
    std::map<uint16_t, std::vector<char>> unacked;
    std::map<uint16_t, bool> acked;
    uint16_t window_size;
};
using namespace std;
uint16_t window_size;
std::map<int, struct connection *> cons;
struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;
int send_data(int conn_id, char *buffer, int len)
{
    int size = 0;
    pthread_mutex_lock(&cons[conn_id]->con_lock);

    /* We will write code here as to not have sync problems with sender_handler */
    SenderState *s = (SenderState *)cons[conn_id]->sender_state;
    while (size < len) {
        uint16_t in_flight = s->next_seq - s->send_base;
        if (in_flight >= s->window_size) {
            pthread_mutex_unlock(&cons[conn_id]->con_lock);
            return size > 0 ? size : -1;
        }
        int chunk = min(len - size, MAX_DATA_SIZE);
        struct poli_tcp_data_hdr data;
        data.conn_id = conn_id;
        data.len = htons(chunk);
        data.protocol_id = POLI_PROTOCOL_ID;
        data.seq_num = htons(s->next_seq);
        data.type = TYPE_DATA;
        char buf[MAX_SEGMENT_SIZE];
        memcpy(buf, &data, sizeof(data));
        memcpy(buf + sizeof(data), buffer + size, chunk);
        int rc = send(cons[conn_id]->sockfd, buf, sizeof(data) + chunk, 0);
        s->unacked[s->next_seq] = std::vector<char>(buf, buf + sizeof(data) + chunk);
        s->acked[s->next_seq] = false;
        s->next_seq++;
        size += chunk;
    }
    pthread_mutex_unlock(&cons[conn_id]->con_lock);
    return size;
}
void *sender_handler(void *arg)
{
    int res = 0;
    char buf[MAX_SEGMENT_SIZE];
    while (1) {
        if (cons.size() == 0) {
            continue;
        }
        int conn_id = -1;
        do {
            res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);
        if (conn_id == -1 || cons.find(conn_id) == cons.end()) {
            continue;
        }
        pthread_mutex_lock(&cons[conn_id]->con_lock);
        /* Handle segment received from the receiver. We use this between locks
        as to not have synchronization issues with the send_data calls which are
        on the main thread */
        struct poli_tcp_ctrl_hdr *control = (struct poli_tcp_ctrl_hdr *)buf;
        SenderState *s = (SenderState *)cons[conn_id]->sender_state;
        if (res > 0 && control->type == TYPE_ACK) {
            uint16_t ack = ntohs(control->ack_num);
        if (ack > s->send_base) {
            s->unacked.erase(s->unacked.begin(), s->unacked.lower_bound(ack));
            s->acked.erase(s->acked.begin(), s->acked.lower_bound(ack));
            s->send_base = ack;
        }
        } else if (res == -1) {
            for (auto &pair : s->unacked) {
                if (!s->acked[pair.first]) {
                    send(cons[conn_id]->sockfd, pair.second.data(), pair.second.size(), 0);
                }
            }
        }
        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }
}
int setup_connection(uint32_t ip, uint16_t port)
{
    /* Implement the sender part of the Three Way Handshake. Blocks
    until the connection is established */
    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    con->sender_state = new SenderState();
    SenderState *s = (SenderState *)con->sender_state;
    s->next_seq = 0;
    s->send_base = 0;
    s->window_size = window_size;
    int conn_id = cons.size();
    con->receiver_state = NULL;
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    /* // This can be used to set a timer on a socket 
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    } */
    struct poli_tcp_ctrl_hdr syn;
    syn.protocol_id = POLI_PROTOCOL_ID;
    syn.conn_id = conn_id;
    syn.type = TYPE_SYN;
    syn.ack_num = 0;
    syn.recv_window = 0;
    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(BASE_PORT);
    addr.sin_addr.s_addr = ip;
    socklen_t slen = sizeof(addr);
    int rc = sendto(con->sockfd, &syn, sizeof(syn), 0,
                     (struct sockaddr*)&addr, sizeof(addr));
    DEBUG_PRINT("Sending SYN to server\n");
    struct poli_tcp_ctrl_hdr synack;
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 0;
    sockaddr_in new_addr;
    socklen_t nslen = sizeof(new_addr);
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    do {
        rc = recvfrom(con->sockfd, &synack, sizeof(synack), 0, 
                    (struct sockaddr *)&new_addr, &nslen);
        if (rc < 0) {
            DEBUG_PRINT("Timeout, retransmit SYN\n");
            sendto(con->sockfd, &syn, sizeof(syn), 0,
                (struct sockaddr*)&addr, sizeof(addr));
            continue;
        }
    } while(rc < 0 || synack.protocol_id != POLI_PROTOCOL_ID || synack.type != TYPE_SYN_ACK);
    uint16_t new_port = ntohs(synack.recv_window);
    DEBUG_PRINT("Received SYN-ACK, new port %d\n", new_port);
    addr.sin_port = htons(new_port);
    rc = connect(con->sockfd, (struct sockaddr *)&addr, sizeof(addr));
    if(rc < 0) {
        DEBUG_PRINT("connect problems");
    }
    struct poli_tcp_ctrl_hdr ack;
    ack.ack_num = 0;
    ack.conn_id = conn_id;
    ack.protocol_id = POLI_PROTOCOL_ID;
    ack.type = TYPE_ACK;
    ack.recv_window = 0;
    rc = send(con->sockfd, &ack, sizeof(ack), 0);
    DEBUG_PRINT("Sent ACK, connection established\n");
    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    /* We will send the SYN on 8031. Then we will receive a SYN-ACK with the connection
     * port. We can use con->sockfd for both cases, but we will need to update server_addr
     * with the port received via SYN-ACK */
    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on our connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 1;    
    spec.it_value.tv_nsec = 0;    
    spec.it_interval.tv_sec = 1;    
    spec.it_interval.tv_nsec = 0;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;
    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});
    DEBUG_PRINT("Connection established!");
    return conn_id;
}
void init_sender(int speed, int delay)
{
    // bandwidth în bytes/sec
    // long long bandwidth_bytes = (long long)speed * 1000 * 1000 / 8;
    // // RTT în secunde (dus-întors)
    // double rtt_sec = (2.0 * delay) / 1000.0;
    // // window = BDP / segment_size
    window_size = (speed * delay * 1000) / 8;
    if (window_size < 8) window_size = 8;
    printf("Window size: %d\n", window_size);
    pthread_t thread1;
    int ret;
    ret = pthread_create(&thread1, NULL, sender_handler, NULL);
    assert(ret == 0);
}