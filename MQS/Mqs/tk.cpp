// tk.cpp - nit TK: jednim select-om ceka listening soket i sve procese, cita okvire
// i pretvara ih u zahteve za RQ.
#include "tk.h"
#include "buffer_pool.h"
#include "clients.h"
#include "net.h"
#include "protocol.h"
#include "ring_buffer.h"
#include "workers.h"

constexpr int RECV_TIMEOUT_MS = 2000;        // proces koji posalje pola okvira ne sme da zaglavi TK
constexpr int SEND_TIMEOUT_MS = 5000;        // proces koji ne cita ne sme da zaglavi radnika

static SOCKET s_listen = INVALID_SOCKET;
static HANDLE s_thread = NULL;

void request_drop(void* item)
{
    const Request* r = (const Request*)item;
    if (r->block != NULL)
        block_release(r->block);
}

static void post_result(int connId, int reqType, int queueId, int messageId, int code)
{
    Job j = {};
    j.kind = JOB_RESULT;
    j.connId = connId;
    j.reqType = reqType;
    j.queueId = queueId;
    j.messageId = messageId;
    j.code = code;
    job_post(j);
}

static void push_request(const Request& r)
{
    if (!ring_push(g_rq, &r))
        request_drop((void*)&r);             // RQ je zatvoren, niko nece preuzeti blok
}

static void drop_client(int connId)
{
    if (!clients_remove(connId))
        return;
    Request r = {};
    r.type = REQ_CLIENT_GONE;
    r.connId = connId;
    push_request(r);
}

// Cita jedan okvir procesa i pretvara ga u zahtev. false = vezu treba zatvoriti
// (greska pri citanju, nevazeci okvir ili tip koji proces ne sme da salje).
static bool serve_frame(const ClientInfo& ci)
{
    FrameHeader h = {};
    if (!frame_read_header(ci.sock, &h))
        return false;

    Request r = {};
    r.connId = ci.connId;
    switch (h.type) {
    case F_SUBSCRIBE:
        r.type = REQ_SUBSCRIBE;
        if (!proto_read_subscribe(ci.sock, h.length, &r.queueId))
            return false;
        break;
    case F_SEND:
        r.type = REQ_SEND;
        if (!proto_read_send(ci.sock, h.length, &r.queueId, &r.messageId, &r.needAck, &r.block))
            return false;
        if (r.block == NULL) {               // pool je prazan; sadrzaj je procitan i bacen
            post_result(ci.connId, REQ_SEND, r.queueId, r.messageId, R_NO_BUFFER);
            return true;
        }
        break;
    case F_GET_DEAD:
        r.type = REQ_GET_DEAD;
        if (!proto_read_get_dead(ci.sock, h.length, &r.queueId))
            return false;
        break;
    case F_RESEND:
        r.type = REQ_RESEND;
        if (!proto_read_resend(ci.sock, h.length, &r.queueId, &r.messageId))
            return false;
        break;
    case F_CONFIRM:
        r.type = REQ_CONFIRM;
        if (!proto_read_confirm(ci.sock, h.length, &r.queueId, &r.messageId))
            return false;
        break;
    default:
        return false;
    }
    push_request(r);
    return true;
}

static void accept_client()
{
    SOCKET s = accept(s_listen, NULL, NULL);
    if (s == INVALID_SOCKET)
        return;

    net_set_nodelay(s);
    DWORD recvTimeout = RECV_TIMEOUT_MS;
    DWORD sendTimeout = SEND_TIMEOUT_MS;
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (const char*)&recvTimeout, sizeof(recvTimeout));
    setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (const char*)&sendTimeout, sizeof(sendTimeout));

    if (clients_add(s) == 0)                 // 255 procesa je najvise
        closesocket(s);
}

static DWORD WINAPI tk_thread(LPVOID)
{
    ClientInfo clients[MAX_CLIENTS] = {};

    while (g_shutdown == 0) {
        int count = clients_snapshot(clients, MAX_CLIENTS);

        fd_set readable = {};
        FD_ZERO(&readable);
        FD_SET(s_listen, &readable);
        SOCKET highest = s_listen;
        for (int i = 0; i < count; ++i) {
            FD_SET(clients[i].sock, &readable);
            if (clients[i].sock > highest)
                highest = clients[i].sock;
        }

        timeval timeout = {};
        timeout.tv_sec = 0;
        timeout.tv_usec = SELECT_TIMEOUT_MS * 1000;
        int ready = select((int)highest + 1, &readable, NULL, NULL, &timeout);   // prvi argument Windows ignorise
        if (ready == SOCKET_ERROR) {
            Sleep(10);
            continue;
        }
        if (ready == 0)
            continue;

        if (FD_ISSET(s_listen, &readable))
            accept_client();
        for (int i = 0; i < count; ++i) {
            if (FD_ISSET(clients[i].sock, &readable) && !serve_frame(clients[i]))
                drop_client(clients[i].connId);
        }
    }
    return 0;
}

bool tk_start()
{
    s_listen = net_listen(NULL, g_cfg.localPort, SOMAXCONN);
    if (s_listen == INVALID_SOCKET)
        return false;
    s_thread = CreateThread(NULL, 0, tk_thread, NULL, 0, NULL);
    if (s_thread == NULL) {
        closesocket(s_listen);
        s_listen = INVALID_SOCKET;
        return false;
    }
    return true;
}

void tk_wake()
{
    // select ima ogranicenje od SELECT_TIMEOUT_MS, pa nit sama vidi g_shutdown
}

int tk_handles(HANDLE* out, int max)
{
    if (s_thread == NULL || max < 1)
        return 0;
    out[0] = s_thread;
    return 1;
}

void tk_destroy()
{
    if (s_thread != NULL) {
        CloseHandle(s_thread);
        s_thread = NULL;
    }
    if (s_listen != INVALID_SOCKET) {
        closesocket(s_listen);
        s_listen = INVALID_SOCKET;
    }
}

int tk_local_port()
{
    return s_listen != INVALID_SOCKET ? net_local_port(s_listen) : -1;
}