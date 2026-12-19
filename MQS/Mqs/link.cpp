// link.cpp - veza izmedju dva servisa, niti TS i TV.
//
// Soket veze otvara i zatvara samo TV. TS ga koristi pod deljenim zakljucavanjem, a kad
// slanje ne uspe samo ga prekine (shutdown), pa TV to vidi pri citanju i zatvara ga. Zato
// nijedna nit ne moze da koristi soket koji je druga vec zatvorila.
#include "link.h"
#include <ws2tcpip.h>
#include <mstcpip.h>
#include <stdio.h>
#include <stdlib.h>
#include "buffer_pool.h"
#include "dlq.h"
#include "net.h"
#include "pending.h"
#include "protocol.h"
#include "queues.h"
#include "remote_queues.h"
#include "ring_buffer.h"
#include "workers.h"

constexpr int CONNECT_TIMEOUT_MS = 1000;
constexpr int IO_TIMEOUT_MS = 5000;          // pola okvira ili pun bafer ne smeju da zaglave TV i TS
constexpr int HELLO_TIMEOUT_MS = 5000;
constexpr int KEEPALIVE_IDLE_MS = 5000;      // otkriva i drugi racunar koji je nestao bez zatvaranja veze
constexpr int KEEPALIVE_STEP_MS = 1000;
constexpr int MAX_TEST_DELAY_MS = 60000;
constexpr int LOG_QUEUES = 32;               // najvise ID-jeva redova u jednom ispisu

struct Link {
    SOCKET        sock;                      // INVALID_SOCKET kad veze nema
    SRWLOCK       lock;                      // stiti sock: TS deljeno, TV ekskluzivno kad ga menja
    volatile LONG up;                        // 1 = HELLO je razmenjen, TS sme da salje
    SOCKET        listenSock;                // samo servis 1
};

enum RejectReason { REJECT_NONE, REJECT_NO_HELLO, REJECT_SERVICE_ID, REJECT_QUEUE_ID, REJECT_NO_MEMORY };

static Link   s_link = { INVALID_SOCKET, SRWLOCK_INIT, 0, INVALID_SOCKET };
static HANDLE s_ts = NULL;
static HANDLE s_tv = NULL;
static int    s_testDelayMs = 0;             // MQS_TEST_TS_DELAY_MS
static int    s_lastReject = REJECT_NONE;    // isti razlog se ne ispisuje pri svakom pokusaju
static int    s_connBase = 0;                // pomeraj ID-jeva veza na vezi izmedju servisa

static bool shutting_down()
{
    return InterlockedCompareExchange(&g_shutdown, 0, 0) != 0;
}

// Ceka ms milisekundi u kratkim koracima, da gasenje ne ceka kraj pauze.
static void pause_ms(int ms)
{
    while (ms > 0 && !shutting_down()) {
        int step = ms < SELECT_TIMEOUT_MS ? ms : SELECT_TIMEOUT_MS;
        Sleep((DWORD)step);
        ms -= step;
    }
}

bool link_is_up()
{
    return InterlockedCompareExchange(&s_link.up, 0, 0) != 0;
}

// Brojanje connId pocinje od 1 pri svakom pokretanju, a drugi servis pamti isporucene poruke
// jos 4*T, pa bi posle naseg restarta novu poruku mogao da uzme za staru. Zato MSG nosi
// connId + pomeraj iz vremena pokretanja, a ACK ga vraca i ovde se oduzima. Drugom servisu je
// to samo oznaka posiljaoca. Pomeraj raste za 128 na svakih 100 ms i ponavlja se posle ~9 dana.
static int conn_base()
{
    FILETIME ft = {};
    GetSystemTimeAsFileTime(&ft);
    ULONGLONG t = ((ULONGLONG)ft.dwHighDateTime << 32) | ft.dwLowDateTime;     // jedinica je 100 ns
    return (int)((t / 1000000) & 0x7FFFFF) << 7;
}

//  nit TS

static bool send_msg_frame(const OutFrame& f)
{
    OutFrame out = f;
    out.senderConnId += s_connBase;
    return proto_send_msg(s_link.sock, &out);
}

// Salje okvir ako veza postoji. Neuspelo slanje moze da ostavi pola okvira na vezi, pa se
// veza prekida; zatvara je TV.
static void link_send(const OutFrame& f)
{
    AcquireSRWLockShared(&s_link.lock);
    if (link_is_up()) {
        bool ok = f.type == OUT_MSG ? send_msg_frame(f)
            : proto_send_ack(s_link.sock, f.queueId, f.messageId, f.senderConnId);
        if (!ok) {
            InterlockedExchange(&s_link.up, 0);
            shutdown(s_link.sock, SD_BOTH);
        }
    }
    ReleaseSRWLockShared(&s_link.lock);
}

// Poruka sa potvrdom koja je u medjuvremenu obrisana iz Pending-a se ne salje. Rok tece od
// pokusaja slanja, i kad veze nema: to je neuspesan pokusaj, pa TT odlucuje o sledecem.
static void send_message(const OutFrame& f)
{
    PendingKey key = { f.senderConnId, f.queueId, f.messageId };
    if (!f.needAck || pending_exists(&key, f.sendNo)) {
        link_send(f);
        if (f.needAck) {
            pause_ms(s_testDelayMs);
            pending_arm(&key, f.sendNo);
        }
    }
    block_release(f.block);
}

static DWORD WINAPI ts_thread(LPVOID)
{
    OutFrame f = {};
    while (ring_pop(g_po, &f)) {
        if (f.type == OUT_MSG)
            send_message(f);
        else
            link_send(f);                    // izgubljen ACK: posiljalac ponavlja MSG i dobija nov ACK
    }
    return 0;
}

//  nit TV: uspostavljanje veze

// Servis 1: ceka drugi servis najvise SELECT_TIMEOUT_MS.
static SOCKET accept_peer()
{
    int ready = net_wait_readable(s_link.listenSock, SELECT_TIMEOUT_MS);
    if (ready < 0)
        pause_ms(SELECT_TIMEOUT_MS);
    return ready == 1 ? accept(s_link.listenSock, NULL, NULL) : INVALID_SOCKET;
}

// Ceka ishod neblokirajuceg povezivanja u kratkim koracima.
static bool wait_connected(SOCKET s)
{
    for (int waited = 0; waited < CONNECT_TIMEOUT_MS && !shutting_down(); waited += SELECT_TIMEOUT_MS) {
        fd_set writable, failed;
        FD_ZERO(&writable);
        FD_ZERO(&failed);
        FD_SET(s, &writable);
        FD_SET(s, &failed);
        timeval tv = { 0, SELECT_TIMEOUT_MS * 1000 };
        int n = select((int)s + 1, NULL, &writable, &failed, &tv);      // prvi argument Windows ignorise
        if (n != 0)
            return n > 0 && FD_ISSET(s, &writable) && !FD_ISSET(s, &failed);
    }
    return false;
}

// Servis 2: jedan pokusaj povezivanja na peerHost:peerPort.
static SOCKET connect_peer()
{
    char port[16] = {};
    snprintf(port, sizeof(port), "%d", g_cfg.peerPort);
    addrinfo hints = {};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    addrinfo* addr = NULL;
    if (getaddrinfo(g_cfg.peerHost, port, &hints, &addr) != 0)
        return INVALID_SOCKET;

    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s != INVALID_SOCKET) {
        u_long nonBlocking = 1;
        bool ok = ioctlsocket(s, FIONBIO, &nonBlocking) == 0 &&
            (connect(s, addr->ai_addr, (int)addr->ai_addrlen) == 0 ||
                (WSAGetLastError() == WSAEWOULDBLOCK && wait_connected(s)));
        u_long blocking = 0;
        if (!ok || ioctlsocket(s, FIONBIO, &blocking) != 0) {
            closesocket(s);
            s = INVALID_SOCKET;
        }
    }
    freeaddrinfo(addr);
    return s;
}

static void set_options(SOCKET s)
{
    net_set_nodelay(s);
    DWORD timeout = IO_TIMEOUT_MS;
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (const char*)&timeout, sizeof(timeout));
    setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (const char*)&timeout, sizeof(timeout));

    tcp_keepalive alive = { 1, KEEPALIVE_IDLE_MS, KEEPALIVE_STEP_MS };
    DWORD got = 0;
    WSAIoctl(s, SIO_KEEPALIVE_VALS, &alive, sizeof(alive), NULL, 0, &got, NULL, NULL);
}

// Soket se upisuje pre HELLO, da link_wake moze da prekine i razmenu; TS ga ne koristi
// dok up ne postane 1.
static void link_attach(SOCKET s)
{
    AcquireSRWLockExclusive(&s_link.lock);
    s_link.sock = s;
    ReleaseSRWLockExclusive(&s_link.lock);
}

// Zatvara vezu. Prekid ide pre zakljucavanja, da TS koji je usred slanja pusti zakljucavanje.
// Spisak udaljenih redova ostaje i tokom prekida. Zove samo TV.
static void link_down()
{
    InterlockedExchange(&s_link.up, 0);
    shutdown(s_link.sock, SD_BOTH);
    CancelIoEx((HANDLE)s_link.sock, NULL);
    AcquireSRWLockExclusive(&s_link.lock);
    closesocket(s_link.sock);
    s_link.sock = INVALID_SOCKET;
    ReleaseSRWLockExclusive(&s_link.lock);
}

// Ceka pocetak okvira. Vraca false pri gasenju, prekidu ili posle timeoutMs.
static bool wait_frame(SOCKET s, int timeoutMs)
{
    ULONGLONG t0 = GetTickCount64();
    while (!shutting_down() && GetTickCount64() - t0 < (ULONGLONG)timeoutMs) {
        int ready = net_wait_readable(s, SELECT_TIMEOUT_MS);
        if (ready != 0)
            return ready == 1;
    }
    return false;
}

// Razmena HELLO okvira i provera drugog servisa. Vraca razlog odbijanja ili REJECT_NONE.
static RejectReason exchange_hello(SOCKET s, int* peerId, int* ids, int* count)
{
    FrameHeader h = {};
    if (!proto_send_hello(s, g_cfg.serviceId, g_cfg.queueIds, g_cfg.queueCount) ||
        !wait_frame(s, HELLO_TIMEOUT_MS) || !frame_read_header(s, &h) || h.type != F_HELLO ||
        !proto_read_hello(s, h.length, peerId, ids, MAX_HELLO_QUEUES, count))
        return REJECT_NO_HELLO;
    if (*peerId == g_cfg.serviceId)
        return REJECT_SERVICE_ID;
    if (remote_conflicts_with_local(ids, *count))
        return REJECT_QUEUE_ID;
    return remote_set(ids, *count) ? REJECT_NONE : REJECT_NO_MEMORY;
}

static void log_reject(RejectReason reason)
{
    if (reason == s_lastReject || shutting_down())
        return;
    s_lastReject = reason;
    const char* text = "drugi servis nije poslao ispravan HELLO";
    if (reason == REJECT_SERVICE_ID)
        text = "drugi servis ima isti ID servisa";
    else if (reason == REJECT_QUEUE_ID)
        text = "isti ID reda postoji na oba servisa";
    else if (reason == REJECT_NO_MEMORY)
        text = "nema memorije za spisak udaljenih redova";
    printf("Veza je odbijena: %s\n", text);
    fflush(stdout);
}

static void log_up(int peerId, const int* ids, int count)
{
    char list[LOG_QUEUES * 12 + 8] = {};     // ID reda ima najvise 11 znakova
    int  len = 0;
    for (int i = 0; i < count && i < LOG_QUEUES; ++i)
        len += snprintf(list + len, sizeof(list) - (size_t)len, " %d", ids[i]);
    printf("Veza sa servisom %d je uspostavljena, udaljeni redovi (%d):%s%s\n", peerId, count, list,
        count > LOG_QUEUES ? " ..." : "");
    fflush(stdout);
}

//  nit TV: citanje

// Poruka za lokalni red koju je poslao drugi servis. Ako nije upisana (nema bloka, reda ili
// memorije), ne odgovara se nista: posiljalac ponavlja poruku sa potvrdom. Za vec isporucenu
// poruku prethodni ACK je izgubljen ili kasni, pa se salje ponovo.
static void handle_msg(const InMsg& m)
{
    if (m.block == NULL)
        return;                              // pool je pun, sadrzaj je procitan i bacen
    LocalQueue* q = queue_find(m.queueId);
    if (q != NULL) {
        QItem it = { m.senderServiceId, m.senderConnId, m.messageId, m.needAck, m.block };
        EnqueueResult res = queue_enqueue(q, &it);
        if (res == ENQ_ADDED) {
            Job j = {};
            j.kind = JOB_DELIVER;
            j.queueId = m.queueId;
            job_post(j);
        } else if (res == ENQ_DUPLICATE_DELIVERED) {
            OutFrame f = {};
            f.type = OUT_ACK;
            f.queueId = m.queueId;
            f.messageId = m.messageId;
            f.senderConnId = m.senderConnId;
            ring_push(g_po, &f);
        }
    }
    block_release(m.block);                  // red ima svoju referencu
}

// Potvrda za poruku poslatu drugom servisu. Kasni ACK (FAILED je vec javljen) samo brise
// poruku iz DLQ, a ponovljen nema sta da obrise.
static void handle_ack(int queueId, int messageId, int wireConnId)
{
    PendingKey key = { wireConnId - s_connBase, queueId, messageId };
    if (!pending_remove(&key)) {
        dlq_remove(queueId, key.connId, messageId);
        return;
    }
    Job j = {};
    j.kind = JOB_NOTIFY;
    j.connId = key.connId;
    j.queueId = queueId;
    j.messageId = messageId;
    j.code = N_DELIVERED;
    job_post(j);
}

// Cita jedan okvir. false = vezu treba zatvoriti.
static bool serve_frame(SOCKET s)
{
    FrameHeader h = {};
    if (!frame_read_header(s, &h))
        return false;
    if (h.type == F_MSG) {
        InMsg m = {};
        if (!proto_read_msg(s, h.length, &m))
            return false;
        handle_msg(m);
        return true;
    }
    if (h.type == F_ACK) {
        int queueId = 0, messageId = 0, senderConnId = 0;
        if (!proto_read_ack(s, h.length, &queueId, &messageId, &senderConnId))
            return false;
        handle_ack(queueId, messageId, senderConnId);
        return true;
    }
    return false;                            // HELLO sme da bude samo prvi okvir
}

static void read_frames(SOCKET s)
{
    while (!shutting_down() && link_is_up()) {
        int ready = net_wait_readable(s, SELECT_TIMEOUT_MS);
        if (ready < 0 || (ready == 1 && !serve_frame(s)))
            return;
    }
}

// Jedna veza od HELLO do prekida.
static void run_connection(SOCKET s)
{
    int peerId = 0, count = 0;
    int ids[MAX_HELLO_QUEUES] = {};
    set_options(s);
    link_attach(s);
    RejectReason reason = exchange_hello(s, &peerId, ids, &count);
    if (reason != REJECT_NONE) {
        link_down();
        log_reject(reason);
        return;
    }

    s_lastReject = REJECT_NONE;
    log_up(peerId, ids, count);
    InterlockedExchange(&s_link.up, 1);
    read_frames(s);
    link_down();
    if (!shutting_down()) {
        printf("Veza sa servisom %d je prekinuta\n", peerId);
        fflush(stdout);
    }
}

static DWORD WINAPI tv_thread(LPVOID)
{
    bool listens = g_cfg.serviceId == 1;
    while (!shutting_down()) {
        SOCKET s = listens ? accept_peer() : connect_peer();
        if (s != INVALID_SOCKET)
            run_connection(s);
        if (!listens)
            pause_ms(RECONNECT_MS);
    }
    return 0;
}

//  upravljanje nitima

// Probni prekidac: koliko TS ceka izmedju slanja i postavljanja roka, da test proveri
// potvrdu koja stigne pre roka.
static int test_delay()
{
    const char* text = getenv("MQS_TEST_TS_DELAY_MS");
    int ms = text != NULL ? atoi(text) : 0;
    if (ms < 0)
        return 0;
    return ms < MAX_TEST_DELAY_MS ? ms : MAX_TEST_DELAY_MS;
}

bool link_start()
{
    if (s_ts != NULL || s_tv != NULL)
        return false;
    s_testDelayMs = test_delay();
    s_lastReject = REJECT_NONE;
    s_connBase = conn_base();
    if (g_cfg.serviceId == 1) {
        s_link.listenSock = net_listen(NULL, g_cfg.peerPort, 1);
        if (s_link.listenSock == INVALID_SOCKET)
            return false;
    }
    s_ts = CreateThread(NULL, 0, ts_thread, NULL, 0, NULL);
    s_tv = CreateThread(NULL, 0, tv_thread, NULL, 0, NULL);
    return s_ts != NULL && s_tv != NULL;
}

// shutdown sam ne mora da prekine slanje koje je vec blokirano u TS-u, pa se otkazuju i
// zahtevi u toku na tom soketu.
void link_wake()
{
    AcquireSRWLockShared(&s_link.lock);
    if (s_link.sock != INVALID_SOCKET) {
        shutdown(s_link.sock, SD_BOTH);
        CancelIoEx((HANDLE)s_link.sock, NULL);
    }
    ReleaseSRWLockShared(&s_link.lock);
}

int link_handles(HANDLE* out, int max)
{
    int n = 0;
    if (s_ts != NULL && n < max)
        out[n++] = s_ts;
    if (s_tv != NULL && n < max)
        out[n++] = s_tv;
    return n;
}

void link_destroy()
{
    if (s_ts != NULL) {
        CloseHandle(s_ts);
        s_ts = NULL;
    }
    if (s_tv != NULL) {
        CloseHandle(s_tv);
        s_tv = NULL;
    }
    if (s_link.listenSock != INVALID_SOCKET) {
        closesocket(s_link.listenSock);
        s_link.listenSock = INVALID_SOCKET;
    }
}

int link_local_port()
{
    return s_link.listenSock != INVALID_SOCKET ? net_local_port(s_link.listenSock) : -1;
}
