// test_tk.cpp - testovi tabele klijenata i niti TK.
// TK radi sa pravom tabelom klijenata i pravim radnicima; sa druge strane veze je sirovi soket.
// Zahteve iz RQ skuplja probna nit, a odgovore (RESULT) cita probni klijent.
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "buffer_pool.h"
#include "clients.h"
#include "net.h"
#include "protocol.h"
#include "ring_buffer.h"
#include "test_util.h"
#include "tk.h"
#include "workers.h"

// Servis ih definise u Mqs/main.cpp, koji nije deo testova.
ServiceConfig g_cfg = {};
volatile LONG g_shutdown = 0;
Ring* g_rq = NULL, * g_po = NULL, * g_jobs = NULL;

//  pomocne funkcije

static bool make_pair(SOCKET* server, SOCKET* client)
{
    SOCKET listener = net_listen("127.0.0.1", 0, 1);
    *server = INVALID_SOCKET;
    *client = INVALID_SOCKET;
    if (listener == INVALID_SOCKET)
        return false;
    *client = net_connect("127.0.0.1", net_local_port(listener));
    if (*client != INVALID_SOCKET)
        *server = accept(listener, NULL, NULL);
    closesocket(listener);
    return *client != INVALID_SOCKET && *server != INVALID_SOCKET;
}

// getsockname uspeva samo na otvorenom soketu.
static bool socket_open(SOCKET s)
{
    sockaddr_in addr = {};
    int len = (int)sizeof(addr);
    return getsockname(s, (sockaddr*)&addr, &len) == 0;
}

// Druga strana je zatvorila vezu (ili je veza prekinuta).
static bool peer_closed(SOCKET s, int ms)
{
    if (net_wait_readable(s, ms) != 1)
        return false;
    char c = 0;
    return recv(s, &c, 1, 0) <= 0;
}

static uint32_t checksum(const char* p, int n)
{
    uint32_t h = 2166136261u;
    for (int i = 0; i < n; ++i) {
        h ^= (unsigned char)p[i];
        h *= 16777619u;
    }
    return h;
}

static void fill_pattern(char* p, int n, int seed)
{
    for (int i = 0; i < n; ++i)
        p[i] = (char)(seed * 17 + i * 7 + 3);
}

static bool wait_until(bool (*cond)(void*), void* arg, int ms)
{
    DWORD t0 = GetTickCount();
    while (!cond(arg)) {
        if (GetTickCount() - t0 > (DWORD)ms)
            return false;
        Sleep(2);
    }
    return true;
}

//  tabela klijenata

struct SendArgs {
    int connId;
    int index;
};

constexpr int SEND_THREADS = 4;
constexpr int SENDS_PER_THREAD = 500;

static int deliver_size(int i)
{
    return (i * 37) % (MAX_MESSAGE_SIZE + 1);
}

static DWORD WINAPI sender_thread(LPVOID p)
{
    SendArgs* a = (SendArgs*)p;
    char data[MAX_MESSAGE_SIZE];
    for (int i = 0; i < SENDS_PER_THREAD; ++i) {
        int size = deliver_size(i);
        fill_pattern(data, size, a->index * 1000 + i);
        BodyDeliver b = { (uint32_t)a->index, (uint32_t)i, (uint32_t)size };
        pack_deliver(&b);
        Client* c = clients_acquire(a->connId);
        if (c == NULL)
            break;
        client_send(c, F_DELIVER, &b, sizeof(b), data, (uint32_t)size);
        clients_release(c);
    }
    return 0;
}

static void test_clients_basic()
{
    CHECK(clients_init());
    CHECK(clients_init());

    SOCKET s1 = 0, c1 = 0, s2 = 0, c2 = 0;
    CHECK(make_pair(&s1, &c1));
    CHECK(make_pair(&s2, &c2));
    int id1 = clients_add(s1);
    int id2 = clients_add(s2);
    CHECK(id1 > 0);
    CHECK(id2 > id1);                                // connId se ne ponavlja

    CHECK(clients_acquire(9999) == NULL);
    CHECK(clients_acquire(0) == NULL);

    CHECK(clients_get_subscription(id1) == -1);
    clients_set_subscription(id1, 5);
    CHECK(clients_get_subscription(id1) == 5);
    CHECK(clients_get_subscription(id2) == -1);
    CHECK(clients_get_subscription(9999) == -1);
    clients_set_subscription(9999, 1);               // nepoznat klijent: nista se ne desava

    ClientInfo list[8] = {};
    CHECK(clients_snapshot(list, 8) == 2);
    bool hasFirst = false, hasSecond = false;
    for (int i = 0; i < 2; ++i) {
        if (list[i].connId == id1 && list[i].sock == s1)
            hasFirst = true;
        if (list[i].connId == id2 && list[i].sock == s2)
            hasSecond = true;
    }
    CHECK(hasFirst && hasSecond);
    CHECK(clients_snapshot(list, 1) == 1);
    CHECK(clients_snapshot(list, 0) == 0);
    CHECK(clients_snapshot(NULL, 8) == 0);

    // Veza se zatvara tek kad je vrate svi koji je koriste.
    Client* a = clients_acquire(id1);
    Client* b = clients_acquire(id1);
    CHECK(a != NULL && a == b);
    CHECK(clients_remove(id1));
    CHECK(!clients_remove(id1));
    CHECK(clients_acquire(id1) == NULL);
    CHECK(clients_get_subscription(id1) == -1);
    CHECK(clients_snapshot(list, 8) == 1);
    CHECK(socket_open(s1));
    CHECK(peer_closed(c1, 1000));                    // druga strana vidi prekid odmah

    BodyNotify n = { 1, 2, N_DELIVERED };
    pack_notify(&n);
    CHECK(!client_send(a, F_NOTIFY, &n, sizeof(n), NULL, 0));      // posle uklanjanja slanje ne uspeva

    clients_release(a);
    CHECK(socket_open(s1));
    clients_release(b);
    CHECK(!socket_open(s1));

    CHECK(clients_remove(id2));
    CHECK(clients_snapshot(list, 8) == 0);
    closesocket(c1);
    closesocket(c2);
    clients_destroy();
    CHECK(clients_add(s1) == 0);                     // bez tabele nema dodavanja
    CHECK(clients_acquire(id2) == NULL);
}

static void test_clients_limit()
{
    CHECK(clients_init());
    constexpr int EXTRA = 3;
    SOCKET servers[MAX_CLIENTS + EXTRA] = {};
    SOCKET peers[MAX_CLIENTS + EXTRA] = {};
    int ids[MAX_CLIENTS + EXTRA] = {};

    int made = 0;
    for (int i = 0; i < MAX_CLIENTS + EXTRA; ++i)
        if (make_pair(&servers[i], &peers[i]))
            ++made;
    CHECK(made == MAX_CLIENTS + EXTRA);

    int added = 0;
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        ids[i] = clients_add(servers[i]);
        if (ids[i] > 0)
            ++added;
    }
    CHECK(added == MAX_CLIENTS);
    for (int i = MAX_CLIENTS; i < MAX_CLIENTS + EXTRA; ++i) {
        ids[i] = clients_add(servers[i]);
        CHECK(ids[i] == 0);                          // tabela je puna
    }

    bool distinct = true;
    for (int i = 0; i < MAX_CLIENTS; ++i)
        for (int j = i + 1; j < MAX_CLIENTS; ++j)
            if (ids[i] == ids[j])
                distinct = false;
    CHECK(distinct);

    CHECK(clients_remove(ids[10]));
    int again = clients_add(servers[MAX_CLIENTS]);   // jedno mesto se oslobodilo
    CHECK(again > 0);
    CHECK(clients_add(servers[MAX_CLIENTS + 1]) == 0);

    ClientInfo list[MAX_CLIENTS] = {};
    CHECK(clients_snapshot(list, MAX_CLIENTS) == MAX_CLIENTS);

    clients_destroy();                               // zatvara sve preostale veze
    int closedServers = 0;
    int eofPeers = 0;
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (i != 10 && !socket_open(servers[i]))
            ++closedServers;
        if (peer_closed(peers[i], 1000))
            ++eofPeers;
    }
    CHECK(closedServers == MAX_CLIENTS - 1);
    CHECK(eofPeers == MAX_CLIENTS);
    for (int i = 0; i < MAX_CLIENTS + EXTRA; ++i) {
        closesocket(peers[i]);
        if (i >= MAX_CLIENTS + 1)
            closesocket(servers[i]);                 // njih tabela nije primila
    }

    CHECK(clients_init());                           // posle clients_destroy moze iznova
    SOCKET s = 0, c = 0;
    CHECK(make_pair(&s, &c));
    CHECK(clients_add(s) > 0);
    closesocket(c);
    clients_destroy();
}

static void test_clients_send()
{
    CHECK(clients_init());
    SOCKET s = 0, c = 0;
    CHECK(make_pair(&s, &c));
    int id = clients_add(s);
    CHECK(id > 0);

    // Cetiri niti salju na istu vezu; okviri se ne mesaju i svaka nit ima svoj redosled.
    SendArgs args[SEND_THREADS] = {};
    HANDLE threads[SEND_THREADS] = {};
    for (int i = 0; i < SEND_THREADS; ++i) {
        args[i].connId = id;
        args[i].index = i;
        threads[i] = CreateThread(NULL, 0, sender_thread, &args[i], 0, NULL);
    }

    int next[SEND_THREADS] = {};
    int bad = 0;
    int received = 0;
    char buf[MAX_MESSAGE_SIZE] = {};
    char expected[MAX_MESSAGE_SIZE] = {};
    for (int k = 0; k < SEND_THREADS * SENDS_PER_THREAD; ++k) {
        if (net_wait_readable(c, 5000) != 1)
            break;
        FrameHeader h = {};
        int q = 0, m = 0, size = 0;
        if (!frame_read_header(c, &h) || h.type != F_DELIVER ||
            !proto_read_deliver(c, h.length, &q, &m, buf, sizeof(buf), &size)) {
            ++bad;
            break;
        }
        ++received;
        if (q < 0 || q >= SEND_THREADS || m != next[q]++ || size != deliver_size(m)) {
            ++bad;
            continue;
        }
        fill_pattern(expected, size, q * 1000 + m);
        if (memcmp(buf, expected, (size_t)size) != 0)
            ++bad;
    }
    CHECK(received == SEND_THREADS * SENDS_PER_THREAD);
    CHECK(bad == 0);
    WaitForMultipleObjects(SEND_THREADS, threads, TRUE, 5000);
    for (int i = 0; i < SEND_THREADS; ++i)
        CloseHandle(threads[i]);

    clients_destroy();
    closesocket(c);
}

struct ChurnState {
    volatile LONG hotId;
    volatile LONG stop;
};

static DWORD WINAPI churn_reader(LPVOID p)
{
    ChurnState* st = (ChurnState*)p;
    while (InterlockedExchangeAdd(&st->stop, 0) == 0) {
        Client* c = clients_acquire((int)InterlockedExchangeAdd(&st->hotId, 0));
        if (c != NULL)
            clients_release(c);
    }
    return 0;
}

static void test_clients_failed_send()
{
    CHECK(clients_init());
    SOCKET s = 0, c = 0;
    CHECK(make_pair(&s, &c));
    int id = clients_add(s);
    Client* a = clients_acquire(id);
    CHECK(a != NULL);

    BodyNotify n = { 1, 2, N_DELIVERED };
    pack_notify(&n);
    CHECK(client_send(a, F_NOTIFY, &n, sizeof(n), NULL, 0));
    FrameHeader h = {};
    CHECK(frame_read_header(c, &h) && h.type == F_NOTIFY);
    int q = 0, m = 0, status = 0;
    CHECK(proto_read_notify(c, h.length, &q, &m, &status) && q == 1 && m == 2 && status == N_DELIVERED);
    CHECK(!peer_closed(c, 100));                     // uspelo slanje ne dira vezu

    // Okvir koji primalac ne bi prihvatio se ne salje, a veza se prekida.
    static char tooLong[100000] = {};
    CHECK(!client_send(a, F_NOTIFY, &n, sizeof(n), tooLong, sizeof(tooLong)));
    CHECK(peer_closed(c, 1000));

    clients_release(a);
    clients_destroy();
    closesocket(c);
}

static void test_clients_churn()
{
    CHECK(clients_init());
    ChurnState st = {};
    HANDLE readers[3] = {};
    for (int i = 0; i < 3; ++i)
        readers[i] = CreateThread(NULL, 0, churn_reader, &st, 0, NULL);

    int failures = 0;
    for (int round = 0; round < 300; ++round) {
        SOCKET s = 0, c = 0;
        if (!make_pair(&s, &c)) {
            ++failures;
            continue;
        }
        int id = clients_add(s);
        InterlockedExchange(&st.hotId, id);
        Sleep(0);
        if (!clients_remove(id))
            ++failures;
        closesocket(c);
    }
    InterlockedExchange(&st.stop, 1);
    WaitForMultipleObjects(3, readers, TRUE, 5000);
    for (int i = 0; i < 3; ++i)
        CloseHandle(readers[i]);
    CHECK(failures == 0);

    ClientInfo list[4] = {};
    CHECK(clients_snapshot(list, 4) == 0);
    clients_destroy();
}

static void test_clients_shutdown_all()
{
    CHECK(clients_init());
    SOCKET s[3] = {}, c[3] = {};
    for (int i = 0; i < 3; ++i) {
        CHECK(make_pair(&s[i], &c[i]));
        CHECK(clients_add(s[i]) > 0);
    }
    clients_shutdown_all();
    int eof = 0;
    for (int i = 0; i < 3; ++i)
        if (peer_closed(c[i], 1000))
            ++eof;
    CHECK(eof == 3);

    ClientInfo list[4] = {};
    CHECK(clients_snapshot(list, 4) == 3);           // shutdown ne uklanja iz tabele
    clients_destroy();
    for (int i = 0; i < 3; ++i)
        closesocket(c[i]);
}

//  okruzenje za TK

constexpr int TEST_POOL_BLOCKS = 2048;
constexpr int MAX_GOT = 6000;

struct Got {
    Request  req;                        // req.block je vec vracen u pool
    bool     hadBlock;
    int      size;
    uint32_t sum;
};

static Got           g_got[MAX_GOT];
static volatile LONG g_gotCount;
static HANDLE        g_collector;

static int got_count()
{
    return (int)InterlockedExchangeAdd(&g_gotCount, 0);
}

// Skida zahteve iz RQ, pamti ih i odmah vraca blokove u pool.
static DWORD WINAPI collector_thread(LPVOID)
{
    Request r = {};
    while (ring_pop(g_rq, &r)) {
        int i = got_count();
        if (i < MAX_GOT) {
            Got& g = g_got[i];
            g.req = r;
            g.hadBlock = r.block != NULL;
            g.size = g.hadBlock ? r.block->size : 0;
            g.sum = g.hadBlock ? checksum(r.block->data, r.block->size) : 0;
            g.req.block = NULL;
            InterlockedIncrement(&g_gotCount);
        }
        if (r.block != NULL)
            block_release(r.block);
    }
    return 0;
}

static bool no_queue_take(int, int*, int*, MsgBlock**) { return false; }
static void no_queue_failed(int, int) {}

static bool env_start()
{
    g_shutdown = 0;
    g_gotCount = 0;
    memset(&g_cfg, 0, sizeof(g_cfg));                // port 0: sistem bira slobodan
    if (!net_init() || !pool_init(TEST_POOL_BLOCKS))
        return false;
    g_rq = ring_create((int)sizeof(Request), 64, 4096);
    g_jobs = ring_create((int)sizeof(Job), 64, 4096);
    if (g_rq == NULL || g_jobs == NULL || !clients_init())
        return false;

    WorkerDeps deps = {};
    deps.clientAcquire = clients_acquire;
    deps.clientRelease = clients_release;
    deps.clientSend = client_send;
    deps.queueTake = no_queue_take;
    deps.queueFailed = no_queue_failed;
    if (!workers_start(g_jobs, deps))
        return false;
    g_collector = CreateThread(NULL, 0, collector_thread, NULL, 0, NULL);
    return g_collector != NULL && tk_start();
}

// Isti redosled kao u main-u servisa.
static void env_stop()
{
    InterlockedExchange(&g_shutdown, 1);
    clients_shutdown_all();
    if (g_rq != NULL)
        ring_close(g_rq);
    if (g_jobs != NULL)
        ring_close(g_jobs);
    tk_wake();
    workers_wake();

    HANDLE handles[16] = {};
    int count = tk_handles(handles, 16);
    count += workers_handles(handles + count, 16 - count);
    if (g_collector != NULL)
        handles[count++] = g_collector;
    CHECK(count == 2 + WORKER_COUNT);
    CHECK(WaitForMultipleObjects((DWORD)count, handles, TRUE, 5000) == WAIT_OBJECT_0);

    tk_destroy();
    CHECK(tk_local_port() == -1);
    workers_destroy();
    if (g_collector != NULL)
        CloseHandle(g_collector);
    g_collector = NULL;
    clients_destroy();
    ring_destroy(g_rq, request_drop);
    ring_destroy(g_jobs, job_drop);
    g_rq = g_jobs = NULL;
    CHECK(pool_free_count() == TEST_POOL_BLOCKS);    // nijedan blok nije ostao zadrzan
    pool_destroy();
    net_cleanup();
}

static SOCKET dial()
{
    return net_connect("127.0.0.1", tk_local_port());
}

static int count_clients()
{
    ClientInfo list[MAX_CLIENTS] = {};
    return clients_snapshot(list, MAX_CLIENTS);
}

struct CountArg { int want; };

static bool clients_reached(void* p)
{
    return count_clients() == ((CountArg*)p)->want;
}

static bool wait_clients(int n, int ms)
{
    CountArg a = { n };
    return wait_until(clients_reached, &a, ms);
}

static bool got_reached(void* p)
{
    return got_count() >= ((CountArg*)p)->want;
}

static bool wait_got(int n, int ms)
{
    CountArg a = { n };
    return wait_until(got_reached, &a, ms);
}

static int only_client_id()
{
    ClientInfo list[4] = {};
    return clients_snapshot(list, 4) == 1 ? list[0].connId : 0;
}

static bool read_result(SOCKET c, int* reqType, int* queueId, int* messageId, int* code)
{
    if (net_wait_readable(c, 3000) != 1)
        return false;
    FrameHeader h = {};
    return frame_read_header(c, &h) && h.type == F_RESULT &&
        proto_read_result(c, h.length, reqType, queueId, messageId, code);
}

static void check_got(int i, int type, int connId, int queueId, int messageId, bool needAck, int size, uint32_t sum)
{
    const Got& g = g_got[i];
    CHECK(g.req.type == type);
    CHECK(g.req.connId == connId);
    CHECK(g.req.queueId == queueId);
    CHECK(g.req.messageId == messageId);
    CHECK(g.req.needAck == needAck);
    CHECK(g.hadBlock == (type == REQ_SEND));
    CHECK(g.size == size);
    CHECK(g.sum == sum);
}

//  TK

static void test_tk_requests()
{
    CHECK(env_start());
    SOCKET c = dial();
    CHECK(c != INVALID_SOCKET);
    CHECK(wait_clients(1, 3000));
    int id = only_client_id();
    CHECK(id > 0);

    char data[300] = {};
    char big[MAX_MESSAGE_SIZE] = {};
    fill_pattern(data, 300, 1);
    fill_pattern(big, MAX_MESSAGE_SIZE, 2);

    CHECK(proto_send_subscribe(c, 7));
    CHECK(proto_send_send(c, 8, 9, true, data, 300));
    CHECK(proto_send_send(c, 10, 11, false, NULL, 0));
    CHECK(proto_send_get_dead(c, 5));
    CHECK(proto_send_resend(c, 6, 12));
    CHECK(proto_send_confirm(c, 13, 14));
    CHECK(proto_send_send(c, 1, 2, true, big, MAX_MESSAGE_SIZE));
    CHECK(wait_got(7, 3000));

    check_got(0, REQ_SUBSCRIBE, id, 7, 0, false, 0, 0);
    check_got(1, REQ_SEND, id, 8, 9, true, 300, checksum(data, 300));
    check_got(2, REQ_SEND, id, 10, 11, false, 0, checksum(data, 0));
    check_got(3, REQ_GET_DEAD, id, 5, 0, false, 0, 0);
    check_got(4, REQ_RESEND, id, 6, 12, false, 0, 0);
    check_got(5, REQ_CONFIRM, id, 13, 14, false, 0, 0);
    check_got(6, REQ_SEND, id, 1, 2, true, MAX_MESSAGE_SIZE, checksum(big, MAX_MESSAGE_SIZE));

    // Kad proces nestane, stize REQ_CLIENT_GONE i veza izlazi iz tabele.
    closesocket(c);
    CHECK(wait_got(8, 3000));
    check_got(7, REQ_CLIENT_GONE, id, 0, 0, false, 0, 0);
    CHECK(wait_clients(0, 3000));
    CHECK(got_count() == 8);

    env_stop();
}

static void test_tk_two_clients()
{
    CHECK(env_start());
    SOCKET a = dial();
    CHECK(wait_clients(1, 3000));
    int idA = only_client_id();
    SOCKET b = dial();
    CHECK(wait_clients(2, 3000));
    ClientInfo list[4] = {};
    CHECK(clients_snapshot(list, 4) == 2);
    int idB = list[0].connId == idA ? list[1].connId : list[0].connId;
    CHECK(idA > 0 && idB > 0 && idA != idB);

    CHECK(proto_send_subscribe(a, 21));
    CHECK(proto_send_subscribe(b, 22));
    CHECK(wait_got(2, 3000));
    bool okA = false, okB = false;
    for (int i = 0; i < 2; ++i) {
        okA = okA || (g_got[i].req.connId == idA && g_got[i].req.queueId == 21);
        okB = okB || (g_got[i].req.connId == idB && g_got[i].req.queueId == 22);
    }
    CHECK(okA && okB);

    closesocket(a);
    closesocket(b);
    CHECK(wait_got(4, 3000));
    CHECK(wait_clients(0, 3000));
    env_stop();
}

// Sirovi okvir koji TK mora da odbije; salje se na novu vezu.
static void send_bad_frame(SOCKET c, int kind)
{
    FrameHeader h = {};
    switch (kind) {
    case 0:                                          // DUZINA preko ogranicenja za tip
        h.type = htonl(F_SUBSCRIBE);
        h.length = htonl(1000);
        net_send_all(c, &h, sizeof(h));
        break;
    case 1:                                          // SEND za jedan bajt veci od najveceg
        h.type = htonl(F_SEND);
        h.length = htonl((uint32_t)(sizeof(BodySend) + MAX_MESSAGE_SIZE + 1));
        net_send_all(c, &h, sizeof(h));
        break;
    case 2:                                          // nepoznat tip
        h.type = htonl(999);
        h.length = htonl(4);
        net_send_all(c, &h, sizeof(h));
        break;
    case 3: {                                        // RESULT je za procese, a ne od njih; telo je ispravan CONFIRM
        uint32_t inner[4] = { htonl(F_CONFIRM), htonl((uint32_t)sizeof(BodyConfirm)), htonl(1), htonl(2) };
        h.type = htonl(F_RESULT);
        h.length = htonl((uint32_t)sizeof(inner));
        net_send_all(c, &h, sizeof(h));
        net_send_all(c, inner, sizeof(inner));
        break;
    }
    case 4:                                          // HELLO je za vezu izmedju servisa
        proto_send_hello(c, 1, NULL, 0);
        break;
    case 5: {                                        // polje size ne odgovara DUZINI
        BodySend b = { 1, 2, 0, 20 };
        pack_send(&b);
        char payload[10] = {};
        h.type = htonl(F_SEND);
        h.length = htonl((uint32_t)(sizeof(b) + sizeof(payload)));
        net_send_all(c, &h, sizeof(h));
        net_send_all(c, &b, sizeof(b));
        net_send_all(c, payload, sizeof(payload));
        break;
    }
    case 6:                                          // zaglavlje, pa samo deo tela i prekid
        h.type = htonl(F_CONFIRM);
        h.length = htonl((uint32_t)sizeof(BodyConfirm));
        net_send_all(c, &h, sizeof(h));
        net_send_all(c, "ab", 2);
        closesocket(c);
        break;
    case 7:                                          // zaglavlje, pa pola tela i tisina: istice SO_RCVTIMEO
        h.type = htonl(F_CONFIRM);
        h.length = htonl((uint32_t)sizeof(BodyConfirm));
        net_send_all(c, &h, sizeof(h));
        net_send_all(c, "ab", 2);
        break;
    }
}

static void test_tk_bad_frames()
{
    CHECK(env_start());
    SOCKET good = dial();
    CHECK(wait_clients(1, 3000));
    int goodId = only_client_id();

    int failures = 0;
    for (int kind = 0; kind <= 7; ++kind) {
        int before = got_count();
        SOCKET bad = dial();
        CHECK(wait_clients(2, 3000));
        ClientInfo list[4] = {};
        clients_snapshot(list, 4);
        int badId = list[0].connId == goodId ? list[1].connId : list[0].connId;

        send_bad_frame(bad, kind);
        if (kind != 6 && !peer_closed(bad, kind == 7 ? 6000 : 3000))
            ++failures;                              // TK mora da prekine tu vezu
        if (!wait_got(before + 1, 3000) || g_got[before].req.type != REQ_CLIENT_GONE ||
            g_got[before].req.connId != badId)
            ++failures;
        if (!wait_clients(1, 3000))
            ++failures;
        if (kind != 6)
            closesocket(bad);
    }
    CHECK(failures == 0);

    // Ispravna veza je sve vreme ostala netaknuta.
    int before = got_count();
    CHECK(proto_send_subscribe(good, 40));
    CHECK(wait_got(before + 1, 3000));
    check_got(before, REQ_SUBSCRIBE, goodId, 40, 0, false, 0, 0);
    CHECK(count_clients() == 1);
    closesocket(good);
    env_stop();
}

static void test_tk_no_buffer()
{
    CHECK(env_start());
    SOCKET c = dial();
    CHECK(wait_clients(1, 3000));
    int id = only_client_id();

    // Pool se isprazni; SEND ne dospeva do RQ, a proces dobija RESULT sa R_NO_BUFFER.
    static MsgBlock* held[TEST_POOL_BLOCKS] = {};
    int heldCount = 0;
    for (MsgBlock* b = pool_acquire(); b != NULL; b = pool_acquire())
        held[heldCount++] = b;
    CHECK(heldCount == TEST_POOL_BLOCKS);

    CHECK(proto_send_send(c, 3, 77, true, "abc", 3));
    int reqType = 0, queueId = 0, messageId = 0, code = -1;
    CHECK(read_result(c, &reqType, &queueId, &messageId, &code));
    CHECK(reqType == REQ_SEND && queueId == 3 && messageId == 77 && code == R_NO_BUFFER);

    // Veza je ostala ispravna: sledeci okvir na njoj normalno stize.
    CHECK(proto_send_subscribe(c, 4));
    CHECK(wait_got(1, 3000));
    check_got(0, REQ_SUBSCRIBE, id, 4, 0, false, 0, 0);
    CHECK(got_count() == 1);

    for (int i = 0; i < heldCount; ++i)
        block_release(held[i]);

    CHECK(proto_send_send(c, 3, 78, true, "abc", 3));
    CHECK(wait_got(2, 3000));
    check_got(1, REQ_SEND, id, 3, 78, true, 3, checksum("abc", 3));

    closesocket(c);
    CHECK(wait_clients(0, 3000));
    env_stop();
}

static void test_tk_max_clients()
{
    CHECK(env_start());
    constexpr int TOTAL = 300;
    static SOCKET socks[TOTAL] = {};
    for (int i = 0; i < TOTAL; ++i) {
        socks[i] = dial();
        CHECK(socks[i] != INVALID_SOCKET);
    }

    // 255 veza ostaje, ostalih 45 TK zatvara odmah.
    CHECK(wait_clients(MAX_CLIENTS, 5000));
    int closedByTk = 0;
    DWORD t0 = GetTickCount();
    while (GetTickCount() - t0 < 5000) {
        closedByTk = 0;
        for (int i = 0; i < TOTAL; ++i)
            if (peer_closed(socks[i], 0))
                ++closedByTk;
        if (closedByTk == TOTAL - MAX_CLIENTS)
            break;
        Sleep(5);
    }
    CHECK(closedByTk == TOTAL - MAX_CLIENTS);
    CHECK(count_clients() == MAX_CLIENTS);
    CHECK(got_count() == 0);                         // odbijene veze nisu bile u tabeli, pa nema REQ_CLIENT_GONE

    // Svih 255 prihvacenih veza se opsluzuje: svaka salje po jedan okvir.
    int sent = 0;
    for (int i = 0; i < TOTAL; ++i)
        if (!peer_closed(socks[i], 0) && proto_send_subscribe(socks[i], 1000 + i))
            ++sent;
    CHECK(sent == MAX_CLIENTS);
    CHECK(wait_got(MAX_CLIENTS, 5000));
    bool seenQueue[TOTAL] = {};
    int distinctQueues = 0;
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        int q = g_got[i].req.queueId - 1000;
        if (g_got[i].req.type == REQ_SUBSCRIBE && q >= 0 && q < TOTAL && !seenQueue[q]) {
            seenQueue[q] = true;
            ++distinctQueues;
        }
    }
    CHECK(distinctQueues == MAX_CLIENTS);
    CHECK(got_count() == MAX_CLIENTS);

    // Kad se nekoliko veza zatvori, mesta se oslobadjaju za nove.
    int closedNow = 0;
    for (int i = 0; i < TOTAL && closedNow < 10; ++i) {
        if (!peer_closed(socks[i], 0)) {
            closesocket(socks[i]);
            socks[i] = INVALID_SOCKET;
            ++closedNow;
        }
    }
    CHECK(closedNow == 10);
    CHECK(wait_clients(MAX_CLIENTS - 10, 5000));
    CHECK(wait_got(MAX_CLIENTS + 10, 3000));
    int gone = 0;
    for (int i = MAX_CLIENTS; i < got_count(); ++i)
        if (g_got[i].req.type == REQ_CLIENT_GONE)
            ++gone;
    CHECK(gone == 10);

    SOCKET fresh[10] = {};
    for (int i = 0; i < 10; ++i)
        fresh[i] = dial();
    CHECK(wait_clients(MAX_CLIENTS, 5000));

    for (int i = 0; i < 10; ++i)
        closesocket(fresh[i]);
    for (int i = 0; i < TOTAL; ++i)
        if (socks[i] != INVALID_SOCKET)
            closesocket(socks[i]);
    CHECK(wait_clients(0, 10000));
    env_stop();
}

constexpr int LOAD_CLIENTS = 4;
constexpr int LOAD_MESSAGES = 500;

struct LoadArgs {
    SOCKET sock;
    int    index;
    bool   ok;
};

static int load_size(int index, int i)
{
    return (i * 13 + index * 5) % (MAX_MESSAGE_SIZE + 1);
}

static DWORD WINAPI load_sender(LPVOID p)
{
    LoadArgs* a = (LoadArgs*)p;
    char data[MAX_MESSAGE_SIZE] = {};
    a->ok = true;
    for (int i = 0; i < LOAD_MESSAGES; ++i) {
        int size = load_size(a->index, i);
        fill_pattern(data, size, a->index * 1000 + i);
        if (!proto_send_send(a->sock, a->index, i, (i % 2) == 0, data, size))
            a->ok = false;
    }
    return 0;
}

static void test_tk_load()
{
    CHECK(env_start());
    LoadArgs args[LOAD_CLIENTS] = {};
    HANDLE threads[LOAD_CLIENTS] = {};
    for (int i = 0; i < LOAD_CLIENTS; ++i) {
        args[i].sock = dial();
        args[i].index = i;
    }
    CHECK(wait_clients(LOAD_CLIENTS, 3000));
    for (int i = 0; i < LOAD_CLIENTS; ++i)
        threads[i] = CreateThread(NULL, 0, load_sender, &args[i], 0, NULL);

    CHECK(wait_got(LOAD_CLIENTS * LOAD_MESSAGES, 20000));
    WaitForMultipleObjects(LOAD_CLIENTS, threads, TRUE, 5000);
    for (int i = 0; i < LOAD_CLIENTS; ++i) {
        CHECK(args[i].ok);
        CloseHandle(threads[i]);
    }
    CHECK(got_count() == LOAD_CLIENTS * LOAD_MESSAGES);

    // Po vezi redosled je ocuvan, a sadrzaj je tacan; queueId nosi redni broj klijenta.
    int next[LOAD_CLIENTS] = {};
    int connOf[LOAD_CLIENTS] = {};
    int bad = 0;
    char expected[MAX_MESSAGE_SIZE] = {};
    for (int k = 0; k < LOAD_CLIENTS * LOAD_MESSAGES; ++k) {
        const Got& g = g_got[k];
        int q = g.req.queueId;
        if (g.req.type != REQ_SEND || q < 0 || q >= LOAD_CLIENTS || g.req.messageId != next[q]) {
            ++bad;
            continue;
        }
        int i = next[q]++;
        if (connOf[q] == 0)
            connOf[q] = g.req.connId;
        int size = load_size(q, i);
        fill_pattern(expected, size, q * 1000 + i);
        if (g.req.connId != connOf[q] || g.size != size || g.sum != checksum(expected, size) ||
            g.req.needAck != ((i % 2) == 0))
            ++bad;
    }
    CHECK(bad == 0);
    bool distinct = true;
    for (int i = 0; i < LOAD_CLIENTS; ++i)
        for (int j = i + 1; j < LOAD_CLIENTS; ++j)
            if (connOf[i] == connOf[j])
                distinct = false;
    CHECK(distinct);

    for (int i = 0; i < LOAD_CLIENTS; ++i)
        closesocket(args[i].sock);
    env_stop();
}

static void test_tk_shutdown()
{
    CHECK(env_start());
    SOCKET c[3] = {};
    for (int i = 0; i < 3; ++i)
        c[i] = dial();
    CHECK(wait_clients(3, 3000));

    // Posle g_shutdown = 1 TK zavrsava za manje od 200 ms, i sa vezama koje su jos otvorene.
    HANDLE tk = NULL;
    CHECK(tk_handles(&tk, 1) == 1);
    DWORD t0 = GetTickCount();
    InterlockedExchange(&g_shutdown, 1);
    CHECK(WaitForSingleObject(tk, 2000) == WAIT_OBJECT_0);
    CHECK(GetTickCount() - t0 < 200);

    for (int i = 0; i < 3; ++i)
        closesocket(c[i]);
    env_stop();
}

static void test_tk_start_failure()
{
    memset(&g_cfg, 0, sizeof(g_cfg));
    g_shutdown = 0;
    CHECK(net_init());
    SOCKET taken = net_listen(NULL, 0, 1);
    CHECK(taken != INVALID_SOCKET);
    g_cfg.localPort = net_local_port(taken);

    CHECK(!tk_start());                              // port je zauzet
    CHECK(tk_local_port() == -1);
    HANDLE h = NULL;
    CHECK(tk_handles(&h, 1) == 0);
    tk_destroy();                                    // bezopasno i posle neuspelog pokretanja
    tk_wake();

    closesocket(taken);
    net_cleanup();
}

static void test_request_drop()
{
    CHECK(pool_init(4));
    Request r = {};
    request_drop(&r);                                // bez bloka nista se ne desava
    r.block = pool_acquire();
    CHECK(r.block != NULL && pool_free_count() == 3);
    request_drop(&r);
    CHECK(pool_free_count() == 4);
    pool_destroy();
}

void test_tk()
{
    test_request_drop();

    CHECK(net_init());
    test_clients_basic();
    test_clients_limit();
    test_clients_send();
    test_clients_failed_send();
    test_clients_churn();
    test_clients_shutdown_all();
    net_cleanup();

    test_tk_requests();
    test_tk_two_clients();
    test_tk_bad_frames();
    test_tk_no_buffer();
    test_tk_max_clients();
    test_tk_load();
    test_tk_shutdown();
    test_tk_start_failure();
}